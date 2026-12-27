"""Versões de contrato lidas de dentro da geração e a tela do que muda.

A leitura roda no Python da própria geração: uma sonda (``_contracts_probe.py``) é
copiada para um temporário e executada com ``-I``. A comparação com o estado do último
build usa a mesma regra de ``contract_diff`` que a decisão de converter, de modo que a
tela de atualização e o ``run`` sempre concordam.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantilica.runner.build import (
    BuildState,
    BuildStateError,
    RebuildRequest,
    load_build_state,
)
from quantilica.runner.config import ConfigError
from quantilica.runner.contract_diff import (
    ContractError,
    ContractSnapshot,
    contract_changed,
    describe_change,
    layout_changed,
)
from quantilica.runner.costs import Cost, cost_of
from quantilica.runner.paths import Folders

PROBE_NAME = "_contracts_probe.py"
PROBE_TIMEOUT = 120.0
KILL_AFTER = 5.0
_TAIL = 600

#: Variáveis do operador que nunca chegam aos filhos da geração.
STRIPPED_ENV = ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT")


class ProbeError(Exception):
    """A sonda não rodou ou devolveu algo ilegível."""


@dataclass(frozen=True)
class CommandResult:
    """Saída de um comando: ``timed_out`` vale quando o prazo o encerrou."""

    returncode: int
    stdout: str = ""
    stderr: str = ""
    timed_out: bool = False


#: ``(argv, env, cwd, prazo, espera até o SIGKILL)``; trocável por quem testa.
CommandRunner = Callable[
    [Sequence[str], Mapping[str, str], Path, float, float], CommandResult
]


def clean_environment(base: Mapping[str, str]) -> dict[str, str]:
    """Ambiente dos comandos dentro da geração: sem Python do operador, sem cor."""
    env = {k: v for k, v in base.items() if k not in STRIPPED_ENV}
    env["NO_COLOR"] = "1"
    env["TERM"] = "dumb"
    env.setdefault("LANG", "C.UTF-8")
    return env


def run_command(
    argv: Sequence[str],
    env: Mapping[str, str],
    cwd: Path,
    timeout: float,
    kill_after: float,
) -> CommandResult:
    """Roda ``argv`` em grupo próprio e sem ``stdin``; prazo e ``SIGKILL`` depois."""
    try:
        process = subprocess.Popen(
            list(argv),
            env=dict(env),
            cwd=cwd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            start_new_session=True,
        )
    except OSError as exc:
        return CommandResult(127, "", f"não consegui executar {argv[0]}: {exc}")
    timed_out = False
    try:
        out, err = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        _signal_group(process.pid, signal.SIGTERM)
        try:
            out, err = process.communicate(timeout=kill_after)
        except subprocess.TimeoutExpired:
            _signal_group(process.pid, signal.SIGKILL)
            out, err = process.communicate()
    return CommandResult(process.returncode, out or "", err or "", timed_out)


def _signal_group(pid: int, sig: int) -> None:
    try:
        os.killpg(pid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def tail(text: str) -> str:
    return text.strip()[-_TAIL:]


# --- a sonda -----------------------------------------------------------------------


@dataclass(frozen=True)
class ProbeEntry:
    """O que a sonda leu de um conversor registrado no grupo ``quantilica.lake``."""

    source: str
    conversor: int | None
    datasets: Mapping[str, int]
    pacote: str | None
    versao: str | None
    erro: str | None = None

    def contratos(self) -> dict[str, Any]:
        """A forma gravada no ``geracao.json`` (sem o erro de carga)."""
        return {
            "conversor": self.conversor,
            "datasets": dict(sorted(self.datasets.items())),
            "pacote": self.pacote,
            "versao": self.versao,
        }

    def snapshot(self, layout: int = 1) -> ContractSnapshot:
        """Versões validadas; levanta :class:`ContractError` se estiverem erradas."""
        return ContractSnapshot.from_contratos(
            {"conversor": self.conversor, "datasets": dict(self.datasets)}, layout
        )


def probe_path() -> Path:
    return Path(__file__).with_name(PROBE_NAME)


def run_probe(
    python: Path,
    *,
    mode: str | None = None,
    env: Mapping[str, str],
    runner: CommandRunner = run_command,
    timeout: float = PROBE_TIMEOUT,
    kill_after: float = KILL_AFTER,
) -> Any:
    """Copia a sonda para um temporário e a roda com ``<python> -I``; devolve o JSON."""
    with tempfile.TemporaryDirectory(prefix="quantilica-sonda-") as tmp:
        folder = Path(tmp)
        script = folder / PROBE_NAME
        shutil.copyfile(probe_path(), script)
        argv = [str(python), "-I", str(script), *([mode] if mode else [])]
        result = runner(argv, clean_environment(env), folder, timeout, kill_after)
    if result.timed_out:
        raise ProbeError(f"a sonda passou de {timeout:g} s e foi encerrada")
    if result.returncode != 0:
        raise ProbeError(f"a sonda saiu com {result.returncode}: {tail(result.stderr)}")
    try:
        return json.loads(result.stdout)
    except ValueError as exc:
        raise ProbeError(f"a sonda devolveu algo que não é JSON: {exc}") from exc


def _entry(source: str, raw: Any) -> ProbeEntry:
    if not isinstance(raw, Mapping):
        raise ProbeError(f"sonda: entrada de {source!r} não é um objeto")
    datasets = raw.get("datasets") or {}
    if not isinstance(datasets, Mapping):
        raise ProbeError(f"sonda: datasets de {source!r} não é um objeto")
    erro = raw.get("erro")
    return ProbeEntry(
        source=source,
        conversor=raw.get("conversor"),
        datasets={str(k): v for k, v in datasets.items()},
        pacote=raw.get("pacote"),
        versao=raw.get("versao"),
        erro=str(erro) if erro else None,
    )


def read_contracts(
    python: Path,
    *,
    env: Mapping[str, str],
    runner: CommandRunner = run_command,
    timeout: float = PROBE_TIMEOUT,
    kill_after: float = KILL_AFTER,
) -> dict[str, ProbeEntry]:
    """Lê, de dentro da geração, os conversores e as versões de contrato por fonte."""
    raw = run_probe(
        python, env=env, runner=runner, timeout=timeout, kill_after=kill_after
    )
    if not isinstance(raw, Mapping):
        raise ProbeError("a sonda devolveu algo que não é um objeto")
    return {str(name): _entry(str(name), value) for name, value in raw.items()}


def read_ledger_schema(
    python: Path,
    *,
    env: Mapping[str, str],
    runner: CommandRunner = run_command,
) -> int | None:
    """Versão do esquema do ledger do runner da geração (``None`` se não souber)."""
    raw = run_probe(python, mode="ledger", env=env, runner=runner)
    value = raw.get("ledger_schema") if isinstance(raw, Mapping) else None
    return value if type(value) is int else None


def read_lake_layout(
    python: Path,
    *,
    env: Mapping[str, str],
    runner: CommandRunner = run_command,
) -> int | None:
    """Versão do layout do lake do core da geração (``None`` se não souber)."""
    raw = run_probe(python, mode="layout", env=env, runner=runner)
    value = raw.get("lake_layout") if isinstance(raw, Mapping) else None
    return value if type(value) is int else None


def contracts_json(entries: Mapping[str, ProbeEntry]) -> dict[str, Any]:
    """O campo ``contratos`` do ``geracao.json``, por fonte."""
    return {name: entry.contratos() for name, entry in sorted(entries.items())}


# --- comparação ---------------------------------------------------------------------


@dataclass(frozen=True)
class Rebuild:
    """Uma fonte cuja conversão precisa ser refeita por mudança de contrato."""

    source: str
    antes: ContractSnapshot
    depois: ContractSnapshot
    changes: tuple[str, ...]
    cost: Cost = field(compare=False)

    def request(self, now: datetime | None = None) -> RebuildRequest:
        """O pedido autorizado, para o par exato (antes do último build, depois)."""
        moment = (now or datetime.now(UTC)).astimezone(UTC)
        return RebuildRequest(
            pedida_em=moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
            origem="contrato",
            contrato_antes=self.antes.contratos(),
            contrato_depois=self.depois.contratos(),
            autorizada=True,
            layout_antes=self.antes.layout,
            layout_depois=self.depois.layout,
        )


def _cost(source: str) -> Cost:
    try:
        return cost_of(source)
    except ConfigError:
        return Cost(source, None, None, None, None, "nao_medido", "")


def diff_contracts(
    antes: Mapping[str, ContractSnapshot],
    depois: Mapping[str, ContractSnapshot],
    *,
    converters: Sequence[str] | None = None,
) -> list[Rebuild]:
    """Fontes que pedem reconstrução, pela regra do ``build`` (``contract_changed``).

    ``converters`` limita às fontes ligadas com papel de converter. Fonte sem ``antes``
    (nunca construiu) ou sem ``depois`` (removida) não reconstrói.
    """
    names = sorted(set(antes) & set(depois))
    if converters is not None:
        names = [n for n in names if n in set(converters)]
    found: list[Rebuild] = []
    for name in names:
        before, after = antes[name], depois[name]
        if contract_changed(before, after) or layout_changed(before, after):
            found.append(
                Rebuild(
                    name, before, after, tuple(describe_change(before, after)),
                    _cost(name),
                )
            )  # fmt: skip
    return found


def snapshots_of(contratos: Any, layout: int = 1) -> dict[str, ContractSnapshot]:
    """Versões por fonte de um campo ``contratos`` do ``geracao.json``.

    Entrada ilegível de uma fonte é ignorada: uma geração velha pode não declarar.
    """
    found: dict[str, ContractSnapshot] = {}
    if not isinstance(contratos, Mapping):
        return found
    for name, raw in contratos.items():
        if not isinstance(raw, Mapping):
            continue
        try:
            found[str(name)] = ContractSnapshot.from_contratos(
                {k: raw[k] for k in ("conversor", "datasets") if k in raw}, layout
            )
        except ContractError:
            continue
    return found


def _layout_of(data: Mapping[str, Any] | None) -> int:
    value = data.get("layout_lake") if data else None
    return value if type(value) is int and value >= 1 else 1


def previous_contracts(
    folders: Folders,
    sources: Sequence[str],
    in_use: Mapping[str, Any] | None,
) -> dict[str, ContractSnapshot]:
    """O ``antes`` da tela: o estado do último build; sem ele, o da geração em uso."""
    fallback = snapshots_of(
        in_use.get("contratos") if in_use else None, _layout_of(in_use)
    )
    found: dict[str, ContractSnapshot] = {}
    for name in sources:
        state: BuildState | None
        try:
            state = load_build_state(folders, name)
        except BuildStateError:
            state = None
        if state is not None:
            found[name] = state.snapshot
        elif name in fallback:
            found[name] = fallback[name]
    return found
