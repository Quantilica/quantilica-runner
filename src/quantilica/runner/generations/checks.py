"""As oito conferências antes da troca e a gravação do ``geracao.json``.

Todas rodam e as falhas são somadas: o relatório sai inteiro, para não gastar uma
tentativa por defeito. Cada comando roda com ``cwd`` fora da geração, ``NO_COLOR=1``,
``TERM=dumb``, ``stdin`` fechado, prazo de 120 s e ``SIGKILL`` 5 s depois, e com o
ambiente limpo (sem ``PYTHONPATH``, ``PYTHONHOME``, ``VIRTUAL_ENV``).

As capacidades do ``quantilica`` das fontes (``--out`` no ``check``, ``--from-plan`` e
``--force`` no ``sync``, ``--summary-json``) são lidas uma vez, do ``--help``, na
conferência 6 e gravadas no ``geracao.json``.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import stat
import tempfile
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantilica.runner.config import SourceConfig
from quantilica.runner.contract_diff import ContractError
from quantilica.runner.generations.contracts import (
    KILL_AFTER,
    PROBE_TIMEOUT,
    CommandResult,
    CommandRunner,
    ProbeEntry,
    ProbeError,
    clean_environment,
    contracts_json,
    read_contracts,
    read_lake_layout,
    read_ledger_schema,
    run_command,
    tail,
)
from quantilica.runner.generations.current import (
    GENERATION_FILE,
    Capabilities,
)
from quantilica.runner.generations.layout import NewGeneration
from quantilica.runner.generations.lockfile import (
    LOCK_NAME,
    LockInfo,
    LockOrigin,
    Uv,
    venv_python,
)

CHECK_NAMES = {
    1: "uv pip check",
    2: "a geração é igual ao lock",
    3: "nenhum pacote editável",
    4: "entry points quantilica.lake carregam",
    5: "quantilica --version e runner --help",
    6: "ajuda do quantilica de cada fonte ligada",
    7: "contratos dos conversores",
    8: "interpretador gerenciado e igual ao lock",
}
GENERATION_VERSION = 1
LAKE_GROUP = "quantilica.lake"
_NAME_RUN = re.compile(r"[-_.]+")


def normalize(name: str) -> str:
    """Nome de projeto normalizado (PEP 503)."""
    return _NAME_RUN.sub("-", name).lower()


@dataclass(frozen=True)
class LinkedSource:
    """Uma fonte ligada e os papéis que ela tem neste host."""

    id: str
    roles: tuple[str, ...]

    @property
    def collects(self) -> bool:
        return "coletar" in self.roles

    @property
    def converts(self) -> bool:
        return "converter" in self.roles


def linked_sources(fontes: Mapping[str, SourceConfig]) -> list[LinkedSource]:
    """Fontes ligadas da configuração, em ordem de id."""
    return [
        LinkedSource(i, tuple(s.papel)) for i, s in sorted(fontes.items()) if s.ligada
    ]


@dataclass(frozen=True)
class CheckResult:
    number: int
    ok: bool
    details: tuple[str, ...] = ()

    @property
    def name(self) -> str:
        return CHECK_NAMES[self.number]


@dataclass(frozen=True)
class CheckReport:
    """O que as conferências concluíram: resultados, capacidades e contratos lidos."""

    results: tuple[CheckResult, ...]
    capabilities: Capabilities = field(default_factory=Capabilities)
    contracts: Mapping[str, ProbeEntry] = field(default_factory=dict)
    ledger_schema: int | None = None
    lake_layout: int | None = None

    @property
    def ok(self) -> bool:
        return all(r.ok for r in self.results)

    @property
    def failures(self) -> tuple[CheckResult, ...]:
        return tuple(r for r in self.results if not r.ok)

    def format(self) -> str:
        """Relatório inteiro: uma linha por conferência e o detalhe das que falharam."""
        lines: list[str] = []
        for r in self.results:
            lines.append(f"  [{'ok' if r.ok else 'FALHOU'}] {r.number}. {r.name}")
            lines.extend(f"        {d}" for d in r.details if not r.ok)
        return "\n".join(lines)


# --- execução ------------------------------------------------------------------------


@dataclass
class _Runner:
    """Roda comandos com ``cwd`` fora da geração e junta o que falhou."""

    runner: CommandRunner
    cwd: Path
    timeout: float
    kill_after: float
    venv_env: Mapping[str, str]
    uv: Uv

    def venv(self, argv: Sequence[str]) -> CommandResult:
        return self.runner(argv, self.venv_env, self.cwd, self.timeout, self.kill_after)

    def uv_run(self, args: Sequence[str]) -> CommandResult:
        env = clean_environment(self.uv.env)
        return self.runner(
            [self.uv.executable, *args], env, self.cwd, self.timeout, self.kill_after
        )


def _why(argv: Sequence[str], result: CommandResult, timeout: float) -> str:
    shown = " ".join(argv[:4])
    if result.timed_out:
        return f"{shown}: passou de {timeout:g} s e foi encerrado"
    return (
        f"{shown}: saiu com {result.returncode}: {tail(result.stderr or result.stdout)}"
    )


def _lock_packages(lock_text: str) -> list[dict[str, Any]]:
    try:
        data = tomllib.loads(lock_text)
    except tomllib.TOMLDecodeError:
        return []
    packages = data.get("packages", [])
    return (
        [p for p in packages if isinstance(p, dict)]
        if isinstance(packages, list)
        else []
    )


def _parse_freeze(text: str) -> tuple[dict[str, str | None], list[str]]:
    """``(nome normalizado -> versão, linhas que não dizem o nome)``.

    A linha ``nome @ url`` (instalação por URL) dá o nome e nenhuma versão.
    """
    found: dict[str, str | None] = {}
    odd: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, version = line.partition("==")
        if sep and name and version and " " not in name:
            found[normalize(name)] = version.strip()
            continue
        direct = re.match(r"^([A-Za-z0-9][A-Za-z0-9._-]*)\s*@\s*\S+", line)
        if direct:
            found[normalize(direct.group(1))] = None
        else:
            odd.append(line)
    return found, odd


# --- as conferências -----------------------------------------------------------------


def check_pip(run: _Runner, python: Path) -> CheckResult:
    argv = ["pip", "check", "--python", str(python)]
    result = run.uv_run(argv)
    if result.returncode == 0 and not result.timed_out:
        return CheckResult(1, True)
    return CheckResult(1, False, (_why(["uv", *argv], result, run.timeout),))


def check_equals_lock(run: _Runner, python: Path, lock_text: str) -> CheckResult:
    argv = ["pip", "freeze", "--python", str(python)]
    result = run.uv_run(argv)
    if result.returncode != 0 or result.timed_out:
        return CheckResult(2, False, (_why(["uv", *argv], result, run.timeout),))
    installed, odd = _parse_freeze(result.stdout)
    locked: dict[str, str] = {}
    required: dict[str, str] = {}
    for entry in _lock_packages(lock_text):
        name = normalize(str(entry.get("name", "")))
        version = str(entry.get("version", ""))
        locked[name] = version
        # Entrada com marcador pode não valer neste Python ou sistema.
        if not entry.get("marker"):
            required[name] = version
    details = [f"linha inesperada no freeze: {line}" for line in odd]
    for name in sorted(set(installed) - set(locked)):
        shown = installed[name] or "(instalado por URL)"
        details.append(f"{name} {shown} está instalado e não está no lock")
    for name, version in sorted(installed.items()):
        if version is not None and name in locked and locked[name] != version:
            details.append(f"{name}: instalado {version}, o lock tem {locked[name]}")
    for name in sorted(set(required) - set(installed)):
        details.append(f"{name} {required[name]} está no lock e não foi instalado")
    return CheckResult(2, not details, tuple(details))


def _site_packages(venv: Path) -> list[Path]:
    lib = venv / "lib"
    try:
        return sorted(p / "site-packages" for p in lib.glob("python*") if p.is_dir())
    except OSError:
        return []


def check_not_editable(venv: Path) -> CheckResult:
    editable: list[str] = []
    unreadable: list[str] = []
    for site in _site_packages(venv):
        for direct in sorted(site.glob("*.dist-info/direct_url.json")):
            try:
                data = json.loads(direct.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                unreadable.append(f"{direct.parent.name}: direct_url.json ilegível")
                continue
            info = data.get("dir_info") if isinstance(data, dict) else None
            if isinstance(info, dict) and info.get("editable") is True:
                editable.append(f"{direct.parent.name.removesuffix('.dist-info')}")
    details = [f"{n} está instalado em modo editável" for n in editable] + unreadable
    return CheckResult(3, not details, tuple(details))


def check_entry_points(
    entries: Mapping[str, ProbeEntry] | None,
    error: str | None,
    sources: Sequence[LinkedSource],
) -> CheckResult:
    if entries is None:
        return CheckResult(4, False, (f"não consegui ler os entry points: {error}",))
    details = [
        f"entry point {name} não carrega: {entry.erro}"
        for name, entry in sorted(entries.items())
        if entry.erro
    ]
    for source in sources:
        if source.converts and source.id not in entries:
            details.append(
                f"a fonte {source.id} converte e não tem conversor em {LAKE_GROUP}"
            )
    return CheckResult(4, not details, tuple(details))


def check_commands(run: _Runner, venv: Path) -> CheckResult:
    cli = str(venv / "bin" / "quantilica")
    details: list[str] = []
    for argv in ([cli, "--version"], [cli, "runner", "--help"]):
        result = run.venv(argv)
        if result.returncode != 0 or result.timed_out:
            details.append(_why([Path(argv[0]).name, *argv[1:]], result, run.timeout))
    return CheckResult(5, not details, tuple(details))


def _help_flags(text: str) -> set[str]:
    return set(re.findall(r"--[a-z][a-z0-9-]*", text))


def check_source_help(
    run: _Runner, venv: Path, sources: Sequence[LinkedSource]
) -> tuple[CheckResult, Capabilities]:
    """Conferência 6; devolve também as capacidades (valem para todas as de coleta).

    Uma capacidade só vale se **toda** fonte ligada que coleta a oferece. Sem fonte
    que coleta, nada se lê e todas valem falso.
    """
    cli = str(venv / "bin" / "quantilica")
    details: list[str] = []
    per_source: list[dict[str, bool]] = []
    for source in sources:
        result = run.venv([cli, source.id, "check", "--help"])
        check_help = result.stdout
        if result.returncode != 0 or result.timed_out:
            fallback = run.venv([cli, source.id, "--help"])
            if fallback.returncode != 0 or fallback.timed_out:
                details.append(
                    _why(
                        ["quantilica", source.id, "check", "--help"],
                        fallback if fallback.timed_out else result,
                        run.timeout,
                    )
                )
                continue
            check_help = fallback.stdout
        if not source.collects:
            continue
        sync = run.venv([cli, source.id, "sync", "--help"])
        sync_help = sync.stdout if sync.returncode == 0 and not sync.timed_out else ""
        check_flags, sync_flags = _help_flags(check_help), _help_flags(sync_help)
        per_source.append(
            {
                "check_out": "--out" in check_flags,
                "sync_from_plan": "--from-plan" in sync_flags,
                "sync_force": "--force" in sync_flags,
                "summary_json": "--summary-json" in (check_flags | sync_flags),
            }
        )
    capabilities = Capabilities(
        **{
            f.name: bool(per_source) and all(p[f.name] for p in per_source)
            for f in dataclasses.fields(Capabilities)
        }
    )
    return CheckResult(6, not details, tuple(details)), capabilities


def check_contracts(
    entries: Mapping[str, ProbeEntry] | None,
    error: str | None,
    sources: Sequence[LinkedSource],
) -> CheckResult:
    if entries is None:
        return CheckResult(7, False, (f"não consegui ler os contratos: {error}",))
    details: list[str] = []
    for source in sources:
        entry = entries.get(source.id)
        if not source.converts or entry is None:
            continue
        try:
            entry.snapshot()
        except ContractError as exc:
            details.append(f"{source.id}: {exc}")
    return CheckResult(7, not details, tuple(details))


def check_interpreter(run: _Runner, venv: Path, lock: LockInfo) -> CheckResult:
    details: list[str] = []
    python = venv_python(venv)
    managed = run.uv_run(["python", "dir"])
    if managed.returncode != 0 or managed.timed_out or not managed.stdout.strip():
        details.append(_why(["uv", "python", "dir"], managed, run.timeout))
    else:
        root = Path(os.path.realpath(managed.stdout.strip()))
        real = Path(os.path.realpath(python))
        if not real.is_relative_to(root):
            details.append(
                f"o interpretador {real} não é um Python gerenciado pelo uv ({root}); "
                "o Python do sistema muda por baixo da geração"
            )
    version = run.venv(
        [str(python), "-I", "-c", "import sys;print('%d.%d.%d' % sys.version_info[:3])"]
    )
    found = version.stdout.strip()
    if version.returncode != 0 or version.timed_out:
        details.append(_why([str(python), "-I", "-c"], version, run.timeout))
    elif found != lock.python:
        details.append(f"o Python da geração é {found} e o lock pede {lock.python}")
    return CheckResult(8, not details, tuple(details))


def run_checks(
    generation: Path,
    lock: LockInfo,
    sources: Sequence[LinkedSource],
    uv: Uv,
    *,
    environ: Mapping[str, str] | None = None,
    runner: CommandRunner = run_command,
    timeout: float = PROBE_TIMEOUT,
    kill_after: float = KILL_AFTER,
) -> CheckReport:
    """Roda as oito conferências da geração em ``generation`` e soma as falhas.

    ``lock`` é o que ``validate_lock`` leu; o ``pylock.toml`` é relido da pasta.
    """
    venv = generation / "venv"
    python = venv_python(venv)
    base = os.environ if environ is None else environ
    env = clean_environment(base)
    try:
        lock_text = (generation / LOCK_NAME).read_text(encoding="utf-8")
    except OSError:
        lock_text = ""
    with tempfile.TemporaryDirectory(prefix="quantilica-conferencia-") as tmp:
        run = _Runner(runner, Path(tmp), timeout, kill_after, env, uv)
        entries: dict[str, ProbeEntry] | None = None
        error: str | None = None
        try:
            entries = read_contracts(
                python, env=env, runner=runner, timeout=timeout, kill_after=kill_after
            )
        except ProbeError as exc:
            error = str(exc)
        sixth, capabilities = check_source_help(run, venv, sources)
        results = (
            check_pip(run, python),
            check_equals_lock(run, python, lock_text),
            check_not_editable(venv),
            check_entry_points(entries, error, sources),
            check_commands(run, venv),
            sixth,
            check_contracts(entries, error, sources),
            check_interpreter(run, venv, lock),
        )
        schema: int | None = None
        if entries is not None:
            try:
                schema = read_ledger_schema(python, env=env, runner=runner)
            except ProbeError:
                schema = None
        layout: int | None = None
        if entries is not None:
            try:
                layout = read_lake_layout(python, env=env, runner=runner)
            except ProbeError:
                layout = None
    return CheckReport(results, capabilities, entries or {}, schema, layout)


# --- geracao.json e selagem ----------------------------------------------------------


def generation_info(
    *,
    generation_id: str,
    created_at: datetime,
    lock: LockInfo,
    origin: LockOrigin,
    uv_version: str,
    sources: Sequence[LinkedSource],
    report: CheckReport,
) -> dict[str, Any]:
    """O conteúdo completo do ``geracao.json`` (sem usuário, host nem raiz)."""
    versions = lock.package_versions
    normalized = {normalize(k): v for k, v in versions.items()}
    return {
        "versao": GENERATION_VERSION,
        "id": generation_id,
        "criada_em": created_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "python": lock.python,
        "uv": uv_version,
        "lock_sha256": lock.sha256,
        "origem_lock": origin.kind,
        "origem_lock_detalhe": origin.detail,
        "pacotes": dict(sorted(normalized.items())),
        "fontes": [s.id for s in sources],
        "capacidades": dataclasses.asdict(report.capabilities),
        "contratos": contracts_json(report.contracts),
        "runner": normalized.get("quantilica-runner"),
        "ledger_schema": report.ledger_schema,
        "layout_lake": report.lake_layout,
    }


def make_read_only(folder: Path) -> None:
    """Tira a escrita (``mode & ~0o222``) só de arquivos regulares sob ``folder``.

    Pastas ficam como estão, e links simbólicos são pulados: ``bin/python`` e vizinhos
    do ambiente apontam para o interpretador gerenciado, e um ``chmod`` por eles
    mudaria o binário compartilhado fora da geração (ou falharia, no do sistema).
    """
    for root, _dirs, files in os.walk(folder, followlinks=False):
        for name in files:
            path = os.path.join(root, name)
            mode = os.lstat(path).st_mode
            if stat.S_ISREG(mode):
                os.chmod(path, stat.S_IMODE(mode) & ~0o222)


def finalize_generation(new: NewGeneration, info: Mapping[str, Any]) -> None:
    """Grava o ``geracao.json``, põe a geração em somente leitura e a sela."""
    new.seal(info, chmod=make_read_only)


__all__ = [
    "GENERATION_FILE",
    "CheckReport",
    "CheckResult",
    "LinkedSource",
    "check_commands",
    "check_contracts",
    "check_entry_points",
    "check_equals_lock",
    "check_interpreter",
    "check_not_editable",
    "check_pip",
    "check_source_help",
    "finalize_generation",
    "generation_info",
    "linked_sources",
    "make_read_only",
    "normalize",
    "run_checks",
]
