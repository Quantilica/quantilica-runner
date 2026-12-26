"""Classificação de falha, política de repetição e agendamento da repetição.

* ``classify`` dá a classe de uma falha a partir do exit, do sinal e do fim do log.
* ``RetryPolicy`` decide se a falha merece uma repetição; ``RetryCounter`` conta as
  repetições por fonte e por dia de origem, sob ``flock``.
* ``SystemdScheduler`` é a única peça do pacote que inicia uma unidade do systemd
  (``systemd-run``); os testes nunca a instanciam, e a montagem da linha de comando
  fica em ``build_systemd_run_argv``, função pura.
"""

from __future__ import annotations

import contextlib
import enum
import fcntl
import os
import re
import signal as signal_module
import subprocess
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Protocol

from quantilica.runner.config import RepeticaoConfig
from quantilica.runner.paths import Folders

#: Quanto do fim do log entra na classificação.
LOG_WINDOW = 200_000
#: Quantas linhas da última cadeia de traceback são examinadas.
TRACEBACK_LINES = 20
#: Espera máxima pelo ``flock`` do contador de repetições.
COUNTER_LOCK_WAIT = 10.0
#: Idade, em dias, a partir da qual um contador é apagado.
COUNTER_MAX_AGE_DAYS = 7
#: Variável pela qual a repetição herda o dia de quem a agendou.
ORIGIN_DAY_ENV = "QUANTILICA_RUNNER_DIA_ORIGEM"

EXIT_PARTIAL = 3
EXIT_REBUILD_PENDING = 20
EXIT_LOCAL_INFRA = 75
EXIT_CONFIG = 78
EXIT_TIMEOUT = 124
SIGKILL = int(signal_module.SIGKILL)
#: Saídas de uma rodada encerrada por SIGHUP, SIGINT ou SIGTERM (128 + sinal).
SIGNAL_EXITS = (
    128 + int(signal_module.SIGHUP),
    128 + int(signal_module.SIGINT),
    128 + int(signal_module.SIGTERM),
)


class FailureClass(enum.StrEnum):
    """Classes de falha; os nomes são os aceitos em ``repeticao.categorias``."""

    TIMEOUT = "TIMEOUT"
    OOM_KILLED = "OOM_KILLED"
    SIGNALED = "SIGNALED"
    PARTIAL_SYNC = "PARTIAL_SYNC"
    LOCAL_INFRA = "LOCAL_INFRA"
    CONFIG_ERROR = "CONFIG_ERROR"
    SCRIPT_ERROR = "SCRIPT_ERROR"
    UPSTREAM_UNAVAILABLE = "UPSTREAM_UNAVAILABLE"
    UPSTREAM_CONNECT = "UPSTREAM_CONNECT"
    UPSTREAM_SSL = "UPSTREAM_SSL"
    DATA_PARSE_ERROR = "DATA_PARSE_ERROR"
    GENERIC_FAILURE = "GENERIC_FAILURE"


# --- Classificação ---------------------------------------------------------------

#: Linhas que o próprio runner e o ingest escrevem; nunca são causa da falha.
_IGNORED_PREFIXES = ("[ingest]", "[Alerta]")
#: Rodapé que o runner escreve ao final do log da rodada.
_FOOTER_PREFIXES = ("[resumo]", "[fim]")
_TRACEBACK_HEAD = "Traceback (most recent call last):"
_CHAIN_LINKS = (
    "The above exception was the direct cause of the following exception:",
    "During handling of the above exception, another exception occurred:",
)

_HTTP_5XX = re.compile(r"(?<![\d.])(500|502|503|504)(?![\d.])")
_HTTP_CONTEXT = re.compile(
    r"http|status|server error|bad gateway|service unavailable|gateway time",
    re.IGNORECASE,
)

_RULES: tuple[tuple[FailureClass, tuple[str, ...]], ...] = (
    (FailureClass.SCRIPT_ERROR, ("[erro interno]",)),
    (FailureClass.CONFIG_ERROR, ("[uso]",)),
    (FailureClass.TIMEOUT, ("timed out", "timeouterror")),
    (FailureClass.OOM_KILLED, ("out of memory", "memoryerror")),
    (
        FailureClass.UPSTREAM_SSL,
        ("sslerror", "ssl:", "certificate verify failed", "tlsv1", "tls handshake"),
    ),
    (
        FailureClass.UPSTREAM_CONNECT,
        (
            "connecterror",
            "connection refused",
            "connection reset",
            "name or service not known",
            "temporary failure in name resolution",
            "nodename nor servname",
            "getaddrinfo failed",
            "no route to host",
            "network is unreachable",
        ),
    ),
    (
        FailureClass.DATA_PARSE_ERROR,
        (
            "parse error",
            "parsererror",
            "jsondecodeerror",
            "unicodedecodeerror",
            "error tokenizing",
        ),
    ),
    (
        FailureClass.LOCAL_INFRA,
        (
            "no space left on device",
            "permission denied",
            "permissionerror",
            "read-only file system",
            "disk quota exceeded",
        ),
    ),
)


def _classify_line(line: str) -> FailureClass | None:
    """Classe específica de uma linha, ou ``None`` quando ela não diz nada."""
    low = line.lower()
    for klass, needles in _RULES:
        if any(needle in low for needle in needles):
            return klass
    if _HTTP_5XX.search(line) and _HTTP_CONTEXT.search(line):
        return FailureClass.UPSTREAM_UNAVAILABLE
    return None


def _clean_lines(log_tail: str) -> list[str]:
    """Janela final do log, sem rodapé do runner nem linhas do ingest."""
    lines = log_tail[-LOG_WINDOW:].splitlines()
    kept = [line for line in lines if not line.startswith(_IGNORED_PREFIXES)]
    while kept and (not kept[-1].strip() or kept[-1].startswith(_FOOTER_PREFIXES)):
        kept.pop()
    return kept


def _last_chain(lines: list[str]) -> list[str] | None:
    """Linhas da última cadeia de traceback (inclusive as causas encadeadas)."""
    heads = [i for i, line in enumerate(lines) if line.startswith(_TRACEBACK_HEAD)]
    if not heads:
        return None
    start = heads[-1]
    for head in reversed(heads[:-1]):
        between = lines[head:start]
        if any(link in line for line in between for link in _CHAIN_LINKS):
            start = head
        else:
            break
    return lines[start:]


def _candidates(lines: list[str]) -> list[str]:
    chain = _last_chain(lines)
    scope = chain if chain is not None else lines
    # Só linhas de texto: as de pilha (indentadas) e as de moldura não trazem a causa.
    texts = [
        line
        for line in scope
        if line.strip()
        and not line.startswith((" ", "\t", _TRACEBACK_HEAD))
        and line not in _CHAIN_LINKS
    ]
    return texts[-TRACEBACK_LINES:] if chain is not None else texts


def classify(exit_code: int, signal: int | None, log_tail: str = "") -> FailureClass:
    """Classe da falha. A causa mais recente com categoria específica é a que vale."""
    if exit_code == EXIT_TIMEOUT:
        return FailureClass.TIMEOUT
    if signal is not None:
        return FailureClass.OOM_KILLED if signal == SIGKILL else FailureClass.SIGNALED
    if exit_code in SIGNAL_EXITS:
        # a rodada interrompida (ou um passo que trata o sinal) sai assim, sem sinal
        return FailureClass.SIGNALED
    if exit_code == EXIT_PARTIAL:
        return FailureClass.PARTIAL_SYNC
    if exit_code == EXIT_LOCAL_INFRA:
        return FailureClass.LOCAL_INFRA
    if exit_code == EXIT_CONFIG:
        return FailureClass.CONFIG_ERROR
    for line in reversed(_candidates(_clean_lines(log_tail))):
        found = _classify_line(line)
        if found is not None:
            return found
    return FailureClass.GENERIC_FAILURE


def read_log_tail(path: Path) -> str:
    """Fim do log (até a janela da classificação); log ausente vale texto vazio."""
    try:
        with path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - 4 * LOG_WINDOW))
            data = handle.read()
    except OSError:
        return ""
    return data.decode("utf-8", errors="replace")[-LOG_WINDOW:]


# --- Política de repetição ---------------------------------------------------------


@dataclass(frozen=True)
class RetryDecision:
    """Se repete e, quando não, por quê."""

    retry: bool
    reason: str


@dataclass(frozen=True)
class RetryPolicy:
    """Decide se uma falha vira repetição, a partir de ``[repeticao]``."""

    config: RepeticaoConfig

    def decide(
        self,
        exit_code: int,
        signal: int | None,
        klass: FailureClass | str,
        today_count: int,
        *,
        generation_executable: bool = True,
    ) -> RetryDecision:
        """``today_count`` é quantas repetições a fonte já teve no dia de origem."""
        cfg = self.config
        if not cfg.ativa:
            return RetryDecision(False, "repetição desligada")
        if exit_code == 0 and signal is None:
            return RetryDecision(False, "a rodada terminou bem")
        if exit_code == EXIT_TIMEOUT:
            return RetryDecision(False, "tempo limite não repete")
        if exit_code == EXIT_PARTIAL:
            return RetryDecision(False, "sync parcial não repete")
        if signal is not None or exit_code in SIGNAL_EXITS:
            return RetryDecision(False, "rodada encerrada por sinal não repete")
        if exit_code == EXIT_REBUILD_PENDING:
            return RetryDecision(False, "reconstrução pendente de confirmação")
        if str(klass) not in cfg.categorias:
            return RetryDecision(False, f"classe {klass} fora de repeticao.categorias")
        if not generation_executable:
            return RetryDecision(False, "o executável não é o da geração em uso")
        if today_count >= cfg.max:
            return RetryDecision(False, f"teto de {cfg.max} repetições no dia")
        return RetryDecision(True, "repetir")


class CounterBusy(TimeoutError):
    """O ``flock`` do contador não foi obtido no prazo."""


@contextlib.contextmanager
def flock_wait(
    path: Path,
    *,
    wait: float = COUNTER_LOCK_WAIT,
    step: float = 0.05,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> Iterator[None]:
    """``flock`` exclusivo em ``path`` (criado se faltar), com espera limitada."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        limit = clock() + wait
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if clock() >= limit:
                    raise CounterBusy(
                        f"trava {path.name} ocupada por mais de {wait:g} s"
                    ) from None
                sleep(step)
        yield
    finally:
        os.close(fd)


def origin_day(env: Mapping[str, str], today: date) -> str:
    """Dia de origem (``AAAAMMDD``): o herdado da repetição, ou o de hoje."""
    inherited = env.get(ORIGIN_DAY_ENV, "")
    if re.fullmatch(r"[0-9]{8}", inherited):
        return inherited
    return today.strftime("%Y%m%d")


class RetryCounter:
    """Contador de repetições por fonte e por dia de origem."""

    def __init__(
        self,
        folders: Folders,
        *,
        wait: float = COUNTER_LOCK_WAIT,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._folders = folders
        self._wait = wait
        self._clock = clock
        self._sleep = sleep

    def _paths(self, source: str, day: str) -> tuple[Path, Path]:
        counter = self._folders.retry_counter(source, day)
        return counter, counter.with_name(counter.name + ".lock")

    @staticmethod
    def _read(path: Path) -> int:
        try:
            return max(0, int(path.read_text().strip() or "0"))
        except (OSError, ValueError):
            return 0

    def _locked(self, lock: Path) -> contextlib.AbstractContextManager[None]:
        return flock_wait(lock, wait=self._wait, clock=self._clock, sleep=self._sleep)

    def count(self, source: str, day: str) -> int:
        """Repetições já feitas pela fonte no dia de origem."""
        counter, lock = self._paths(source, day)
        with self._locked(lock):
            return self._read(counter)

    def reserve(self, source: str, day: str, maximum: int) -> int | None:
        """Reserva a próxima repetição: o número (1, 2, ...) ou ``None`` no teto."""
        counter, lock = self._paths(source, day)
        with self._locked(lock):
            current = self._read(counter)
            if current >= maximum:
                return None
            tmp = counter.with_name(f"{counter.name}.{os.getpid()}.tmp")
            tmp.write_text(f"{current + 1}\n")
            os.replace(tmp, counter)
            return current + 1

    def release(self, source: str, day: str) -> None:
        """Devolve uma reserva (o agendamento falhou depois de reservar)."""
        counter, lock = self._paths(source, day)
        with self._locked(lock):
            current = self._read(counter)
            if current > 0:
                tmp = counter.with_name(f"{counter.name}.{os.getpid()}.tmp")
                tmp.write_text(f"{current - 1}\n")
                os.replace(tmp, counter)

    def purge(self, today: date, max_age_days: int = COUNTER_MAX_AGE_DAYS) -> int:
        """Apaga contadores (e suas travas) de mais de ``max_age_days`` dias."""
        folder = self._folders.travas / "repeticoes"
        removed = 0
        if not folder.is_dir():
            return 0
        for path in folder.iterdir():
            match = re.fullmatch(r".+_([0-9]{8})\.n(\.lock)?", path.name)
            if match is None:
                continue
            try:
                day = datetime.strptime(match.group(1), "%Y%m%d").date()
            except ValueError:
                continue
            if (today - day).days > max_age_days:
                with contextlib.suppress(OSError):
                    path.unlink()
                    removed += 1
        return removed


# --- Agendamento -------------------------------------------------------------------


class Scheduler(Protocol):
    """Agenda a repetição de uma fonte."""

    def schedule(
        self,
        fonte: str,
        apos: str,
        unit: str,
        env: Mapping[str, str],
        argv: Sequence[str],
        properties: Mapping[str, str],
    ) -> bool: ...


def repeat_unit_name(source: str, day: str, number: int) -> str:
    """Nome da unidade transitória de uma repetição."""
    return f"quantilica-repeticao-{source}-{day}-{number}"


def build_systemd_run_argv(
    apos: str,
    unit: str,
    env: Mapping[str, str],
    argv: Sequence[str],
    properties: Mapping[str, str],
    *,
    systemd_run: str = "systemd-run",
) -> list[str]:
    """Linha de comando do ``systemd-run`` para uma repetição (função pura)."""
    if not argv:
        raise ValueError("argv da repetição vazio")
    line = [
        systemd_run,
        "--user",
        "--quiet",
        "--collect",
        f"--on-active={apos}",
        f"--unit={unit}",
    ]
    line.extend(f"--setenv={key}={value}" for key, value in env.items())
    for key, value in properties.items():
        line.extend(["-p", f"{key}={value}"])
    line.append("--")
    line.extend(argv)
    return line


class SystemdScheduler:
    """Agenda a repetição como unidade transitória do systemd do usuário.

    É o único código do pacote que inicia unidade. Nenhum teste o executa.
    """

    def __init__(self, systemd_run: str = "systemd-run", timeout: float = 30.0) -> None:
        self.systemd_run = systemd_run
        self.timeout = timeout

    def schedule(
        self,
        fonte: str,
        apos: str,
        unit: str,
        env: Mapping[str, str],
        argv: Sequence[str],
        properties: Mapping[str, str],
    ) -> bool:
        line = build_systemd_run_argv(
            apos, unit, env, argv, properties, systemd_run=self.systemd_run
        )
        try:
            done = subprocess.run(
                line, capture_output=True, timeout=self.timeout, check=False
            )
        except (OSError, subprocess.SubprocessError):
            return False
        return done.returncode == 0


def utc_today(now: float | None = None) -> date:
    """Data UTC de ``now`` (segundos desde a época) ou de agora."""
    moment = datetime.now(UTC) if now is None else datetime.fromtimestamp(now, UTC)
    return moment.date()
