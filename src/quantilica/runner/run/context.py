"""O contexto da rodada: o que as etapas enxergam e o que ela segura até o fim.

``RoundContext`` implementa, sobre ``proc``, os passos que a coleta e a conversão
usam (``run_step`` e ``start_step``): os dois partilham o mesmo log, o mesmo
rastreador do vigia de disco e a mesma marca de interrupção. ``Services`` reúne o que
um teste (ou outra fase) pode trocar: coleta, ledger, agendador, relógios e medidas.
"""

from __future__ import annotations

import os
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from quantilica.runner.collection import Collection
from quantilica.runner.config import RunnerConfig, SourceConfig
from quantilica.runner.deposit import Deposit
from quantilica.runner.disk import DiskWatchdog, FreeFn, free_bytes
from quantilica.runner.failure import Scheduler
from quantilica.runner.generations.current import Capabilities, GenerationInfo
from quantilica.runner.ledgerapi import LedgerAccess
from quantilica.runner.locks import HeldRoundLock, HeldSourceLock
from quantilica.runner.paths import Folders
from quantilica.runner.pools import HeldSlot, PoolSlots, Timeout
from quantilica.runner.proc import (
    Deadline,
    StepHandle,
    StepOutcome,
    StepTracker,
    start_step,
)
from quantilica.runner.proc import run_step as proc_run_step
from quantilica.runner.run import RunOptions, exitcodes
from quantilica.runner.run.state import RoundState
from quantilica.runner.sources import Source
from quantilica.runner.units import read_meminfo

#: Variáveis do ambiente do operador que não podem chegar aos passos.
STRIPPED_ENV = (
    "PYTHONPATH",
    "PYTHONHOME",
    "VIRTUAL_ENV",
    "UV_PROJECT_ENVIRONMENT",
    "QUANTILICA_RUNNER_REEXEC",
)
REEXEC_ENV = "QUANTILICA_RUNNER_REEXEC"
RUN_UID_ENV = "QUANTILICA_RUNNER_RUN_UID"
CA_BUNDLE_ENV = "QUANTILICA_CA_BUNDLE"
DEFAULT_POOL = "network-light"


@dataclass
class Services:
    """O que a rodada recebe de fora; todo campo tem um padrão de produção."""

    collection: Collection | None = None
    ledger: LedgerAccess | None = None
    scheduler: Scheduler | None = None
    #: Relógio de parede (segundos desde a época).
    clock: Callable[[], float] = time.time
    #: Relógio monotônico, dos prazos e das esperas.
    monotonic: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    #: ``{fonte: "pacote.modulo:atributo"}`` dos conversores.
    converters: Mapping[str, str] | None = None
    #: Etapas trocadas por outras, por nome (injeção em testes e em quem embute).
    stages: Mapping[str, Callable[[RoundContext], StageResult]] | None = None
    free_fn: FreeFn = free_bytes
    meminfo: Callable[[], int] = read_meminfo
    cpus: Callable[[], int | None] | None = None
    #: ``sys.prefix`` do processo, para comparar com a geração em uso.
    prefix: Path | None = None
    #: ``(maior, menor, patch)`` do Python do processo.
    python_version: Sequence[int] | None = None
    environ: Mapping[str, str] | None = None
    #: Reexecuta o runner na geração: ``(argv, env) -> código de saída``.
    reexec: Callable[[Sequence[str], Mapping[str, str]], int] | None = None
    #: Texto de ``/proc/self/mountinfo``, para o aviso de sistema de arquivos de rede.
    mountinfo: str | None = None
    install_signals: bool = True
    #: Liga a thread do vigia de disco quando ele se aplica.
    start_watchdog: bool = True
    poll: float = 0.2
    echo: Callable[[str], None] | None = None


@dataclass(frozen=True)
class StageResult:
    """O que uma etapa devolve.

    ``stop`` ``None`` vale "para a rodada quando o código não é 0 nem 3"; a coleta
    devolve ``stop=False`` numa falha porque o registro ainda precisa drenar o que foi
    baixado. ``result`` só vale quando difere do padrão do código de saída (por
    exemplo, ``pulada`` com saída 0). ``silent`` diz que a rodada foi entregue a outro
    processo, que escreve o resumo.
    """

    exit_code: int = 0
    state: Literal["ok", "pulada", "falhou"] | None = None
    reason: str | None = None
    detail: str | None = None
    data: Mapping[str, Any] = field(default_factory=dict)
    stop: bool | None = None
    result: exitcodes.Result | None = None
    signal: int | None = None
    silent: bool = False

    @property
    def stops(self) -> bool:
        if self.stop is not None:
            return self.stop
        return self.exit_code not in (0, int(exitcodes.PARTIAL))

    @property
    def stage_state(self) -> str:
        if self.state is not None:
            return self.state
        return "ok" if self.exit_code in (0, int(exitcodes.PARTIAL)) else "falhou"


class RoundContext:
    """Uma rodada de uma fonte."""

    def __init__(
        self,
        cfg: RunnerConfig,
        source: Source,
        folders: Folders,
        opts: RunOptions,
        services: Services,
        *,
        run_uid: str,
    ) -> None:
        self.cfg = cfg
        self.source = source
        self.folders = folders
        self.opts = opts
        self.services = services
        self.run_uid = run_uid
        self.started = services.clock()
        self.started_mono = services.monotonic()
        self.iniciada_em = self.started
        self.interrupted = threading.Event()
        self.abort = threading.Event()
        self.signal_number: int | None = None
        self.tracker = StepTracker()
        self.log_path = folders.logs(source.id) / f"{run_uid}.log"

        self.collection: Collection | None = None
        self.ledger: LedgerAccess | None = None
        self.deposit: Deposit | None = None
        self.geracao: GenerationInfo | None = None
        self.capabilities: Capabilities = Capabilities()
        self.in_generation = False
        self.round_lock: HeldRoundLock | None = None
        self.lock: HeldSourceLock | None = None
        self.slot: HeldSlot | None = None
        self.watchdog: DiskWatchdog | None = None
        self.deadline: Deadline = Deadline(None, services.monotonic)
        self.pool = DEFAULT_POOL
        self.queue_seconds = 0.0

        self.state: RoundState | None = None
        self.records: dict[str, dict[str, Any]] = {}
        self.previous_records: dict[str, dict[str, Any]] = {}
        self.resumed = False
        self.attempt = 1

        self.exit_code = int(exitcodes.OK)
        self.result: exitcodes.Result | None = None
        self.signal: int | None = None
        self.detail: str | None = None
        self.silent = False
        self.ran = False
        self.ledger_run_open = False

        #: Blocos do resumo que as etapas preenchem (``coleta``, ``registro``...).
        self.blocks: dict[str, dict[str, Any]] = {}
        self.degradations: list[str] = []
        self.plan_mode: str | None = None
        self.peak_memory_mb = 0.0

    # --- a fonte ---------------------------------------------------------------

    @property
    def source_config(self) -> SourceConfig:
        return self.cfg.fontes[self.source.id]

    @property
    def roles(self) -> tuple[str, ...]:
        return self.source_config.papel

    @property
    def environ(self) -> Mapping[str, str]:

        return (
            self.services.environ if self.services.environ is not None else os.environ
        )

    # --- mensagens -------------------------------------------------------------

    def say(self, message: str) -> None:
        """Uma linha no log da rodada e, se há quem ouça, no terminal."""
        try:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            with self.log_path.open("a", encoding="utf-8") as handle:
                handle.write(message.rstrip("\n") + "\n")
        except OSError:
            pass
        echo = self.services.echo
        if echo is None:
            sys.stderr.write(message.rstrip("\n") + "\n")
        else:
            echo(message)

    # --- estado gravado --------------------------------------------------------

    def save(self) -> None:
        """Grava o ``ativa.json``; sem estado ainda (antes da trava), não faz nada."""
        if self.state is not None:
            self.state.save(self.folders.active_round(self.source.id))

    def stage_data(self, stage: str) -> dict[str, Any]:
        """Os ``dados`` gravados da etapa (criados se faltam)."""
        record = self.records.setdefault(stage, {})
        data = record.setdefault("dados", {})
        assert isinstance(data, dict)
        return data

    def set_stage_data(self, stage: str, **values: Any) -> None:
        """Soma ``values`` aos ``dados`` da etapa e grava na hora (subetapa)."""
        self.stage_data(stage).update(values)
        self.save()

    def previous_data(self, stage: str) -> Mapping[str, Any]:
        """Os ``dados`` que a tentativa anterior gravou para a etapa."""
        data = self.previous_records.get(stage, {}).get("dados", {})
        return data if isinstance(data, Mapping) else {}

    # --- o que a coleta e a conversão pedem -------------------------------------

    def executable(self, name: str) -> str:
        """Caminho absoluto de um executável da geração em uso."""
        if self.geracao is None:
            raise RuntimeError("a rodada ainda não resolveu a geração")
        return str(self.geracao.path / "venv" / "bin" / name)

    def env(self) -> dict[str, str]:
        """Ambiente limpo dos filhos: nada do Python do operador."""
        env = {k: v for k, v in self.environ.items() if k not in STRIPPED_ENV}
        env.update(self.source_config.ambiente)
        env[RUN_UID_ENV] = self.run_uid
        env.setdefault("LANG", "C.UTF-8")
        if self.source_config.ca_bundle is not None:
            env[CA_BUNDLE_ENV] = str(self.source_config.ca_bundle)
        return env

    def new_deadline(self, total: float | None) -> Deadline:
        return Deadline(total, self.services.monotonic)

    def _note(self, outcome: StepOutcome) -> StepOutcome:
        self.peak_memory_mb = max(self.peak_memory_mb, outcome.peak_memory_mb)
        return outcome

    def run_step(
        self,
        argv: Sequence[str],
        *,
        name: str,
        env_extra: Mapping[str, str] | None = None,
        pausable: bool = True,
        graceful: Literal["group", "leader"] = "group",
        grace_seconds: float = 10,
        deadline: Deadline | None = None,
    ) -> StepOutcome:
        """Executa um passo em grupo próprio e espera o fim."""
        outcome = proc_run_step(
            argv,
            name=name,
            env=self.env(),
            env_extra=env_extra,
            pausable=pausable,
            graceful=graceful,
            grace_seconds=grace_seconds,
            deadline=deadline,
            interrupted=self.interrupted,
            abort=self.abort,
            tracker=self.tracker,
            log_path=self.log_path,
            poll=self.services.poll,
            sleep=self.services.sleep,
            clock=self.services.monotonic,
        )
        return self._note(outcome)

    def start_step(
        self,
        argv: Sequence[str],
        *,
        name: str,
        env_extra: Mapping[str, str] | None = None,
        pausable: bool = False,
    ) -> StepHandle:
        """Inicia um passo em segundo plano; o ``StepHandle`` espera e encerra."""
        return start_step(
            argv,
            name=name,
            env=self.env(),
            env_extra=env_extra,
            pausable=pausable,
            interrupted=self.interrupted,
            abort=self.abort,
            tracker=self.tracker,
            log_path=self.log_path,
            poll=self.services.poll,
            sleep=self.services.sleep,
            clock=self.services.monotonic,
        )

    # --- pool ------------------------------------------------------------------

    def release_slot(self) -> None:
        if self.slot is not None:
            self.slot.release()
            self.slot = None

    def take_slot(
        self, pool: str, on_wait: Callable[[], None] | None = None
    ) -> HeldSlot | Timeout:
        """Toma um slot de ``pool`` (espera o que ``limites.espera`` permite)."""
        slots = PoolSlots(
            self.folders,
            pool,
            self.cfg.limites.slots[pool],
            self.cfg.limites.espera[pool],
            sleep=self.services.sleep,
            clock=self.services.monotonic,
        )
        taken = slots.acquire(on_wait=on_wait)
        if isinstance(taken, HeldSlot):
            self.slot = taken
        return taken

    # --- fim da rodada ---------------------------------------------------------

    def close(self) -> None:
        """Solta tudo o que a rodada segurava, na ordem inversa da tomada."""
        if self.watchdog is not None:
            self.watchdog.stop()
            self.watchdog = None
        self.release_slot()
        if self.ledger is not None and self.services.ledger is None:
            try:
                self.ledger.close()
            finally:
                self.ledger = None
        if self.lock is not None:
            self.lock.release()
            self.lock = None
        if self.round_lock is not None:
            self.round_lock.release()
            self.round_lock = None
