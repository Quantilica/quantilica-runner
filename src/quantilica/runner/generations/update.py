"""Atualização por gerações: montar, conferir, confirmar, trocar e voltar.

O fluxo de ``update`` recusa cedo quando há rodada em curso, monta a geração nova sem
trava, confere, mostra o que muda e só então toma a trava exclusiva da rodada para
trocar. Quem atualiza nunca abre o ledger: a cópia de segurança antes de uma mudança de
esquema roda dentro da geração em uso, que é quem entende o banco, e a leitura de
``user_version`` na volta é só o cabeçalho do arquivo, em modo somente leitura.
"""

from __future__ import annotations

import contextlib
import os
import re
import signal
import sqlite3
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantilica.runner.build import write_rebuild_request
from quantilica.runner.config import RunnerConfig
from quantilica.runner.contract_diff import ContractSnapshot
from quantilica.runner.generations import lockfile
from quantilica.runner.generations.checks import (
    CheckReport,
    LinkedSource,
    finalize_generation,
    generation_info,
    linked_sources,
    run_checks,
)
from quantilica.runner.generations.contracts import (
    CommandRunner,
    Rebuild,
    clean_environment,
    diff_contracts,
    previous_contracts,
    run_command,
    snapshots_of,
)
from quantilica.runner.generations.current import (
    GenerationError,
    GenerationInfo,
    read_current,
    read_generation,
)
from quantilica.runner.generations.layout import (
    KEEP_NEWEST,
    NoRollbackTarget,
    UpdateLockBusy,
    apply_retention,
    begin_generation,
    current_id,
    make_generation_id,
    promote,
    rollback,
    rollback_target,
    sweep_dead_mountings,
    updating,
)
from quantilica.runner.generations.lockfile import (
    LockError,
    LockInfo,
    LockOrigin,
    Uv,
    UvFailed,
    build_environment,
    fetch_lock,
    generate_lock,
    index_origin,
    is_current_lock,
    lock_requirements,
    require_uv,
    resolve_python,
    validate_lock,
    venv_python,
)
from quantilica.runner.locks import UPDATE_STEP, Busy, HeldRoundLock, RoundLock
from quantilica.runner.paths import Folders
from quantilica.runner.sources import resolve_source

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_NO_TARGET = 3
EXIT_CONFIRMATION = 20
EXIT_BUSY = 75

#: Cópias do ledger que a rotação guarda ao copiar antes de uma troca de esquema.
BACKUP_KEEP = 3
BACKUP_TIMEOUT = 600.0
KILL_AFTER = 5.0
_COPY_NAME = re.compile(r"ledger-\d{8}T\d{6}\.db")

_BACKUP_SCRIPT = (
    "import sys\n"
    "from quantilica.runner.ledger.backup import backup\n"
    "print(backup(sys.argv[1], sys.argv[2], keep=int(sys.argv[3])))\n"
)


# --- tipos -------------------------------------------------------------------------


@dataclass(frozen=True)
class UpdateOptions:
    """O que a linha de comando pediu."""

    lock: str | None = None
    rollback: bool = False
    force: bool = False
    yes: bool = False
    dry_run: bool = False
    keep: int = KEEP_NEWEST
    #: Segundos para esperar as rodadas acabarem; ``None`` é não esperar.
    wait: float | None = None


@dataclass
class UpdateHooks:
    """Pontos onde os testes entram. Produção não os usa."""

    #: Entre as conferências (e a confirmação) e a troca.
    before_swap: Callable[[], None] | None = None
    #: Logo depois que ``atual`` passou a apontar para a geração nova.
    after_swap: Callable[[], None] | None = None


LedgerBackup = Callable[[Path, Path, Path], Path]
Assemble = Callable[[Uv, str, Path, Path], None]
Check = Callable[..., CheckReport]


@dataclass
class UpdateServices:
    """Tudo o que toca o mundo e pode ser trocado por quem testa."""

    uv: Uv
    environ: Mapping[str, str] = field(default_factory=lambda: dict(os.environ))
    now: Callable[[], datetime] = lambda: datetime.now(UTC)
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    step: float = UPDATE_STEP
    out: Callable[[str], None] = print
    #: ``None`` quando não há terminal: confirmação só por ``--sim``.
    confirm: Callable[[str], bool] | None = None
    hooks: UpdateHooks = field(default_factory=UpdateHooks)
    assemble: Assemble = build_environment
    check: Check = run_checks
    backup: LedgerBackup | None = None
    runner: CommandRunner = run_command
    proc: Path = Path("/proc")
    handle_signals: bool = True


@dataclass(frozen=True)
class UpdateOutcome:
    exit_code: int
    message: str = ""
    generation: str | None = None


class _Exit(Exception):
    """Desfaz o fluxo (e a geração em montagem) com a saída pedida."""

    def __init__(self, code: int, message: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class _Interrupted(BaseException):
    def __init__(self, signum: int) -> None:
        super().__init__(signum)
        self.signum = signum


# --- cópia do ledger e esquema -----------------------------------------------------


def backup_ledger(
    python: Path,
    db: Path,
    dest: Path,
    *,
    environ: Mapping[str, str] | None = None,
    runner: CommandRunner = run_command,
    keep: int = BACKUP_KEEP,
) -> Path:
    """Copia o ledger com o código da geração ``python``, que entende o banco.

    O módulo de cópia do servidor embutido roda num processo da própria geração; este
    módulo não o importa. Devolve o caminho da cópia nova.
    """
    env = clean_environment(os.environ if environ is None else environ)
    argv = [str(python), "-I", "-c", _BACKUP_SCRIPT, str(db), str(dest), str(keep)]
    result = runner(argv, env, db.parent, BACKUP_TIMEOUT, KILL_AFTER)
    if result.timed_out:
        raise LockError("a cópia do ledger passou do prazo e foi encerrada")
    lines = result.stdout.strip().splitlines()
    if result.returncode != 0 or not lines:
        detail = (result.stderr.strip().splitlines() or ["sem mensagem"])[-1]
        raise LockError(f"a cópia do ledger falhou: {detail}")
    return Path(lines[-1])


def ledger_user_version(db: Path) -> int | None:
    """``PRAGMA user_version`` do banco em modo somente leitura; ``None`` se não há."""
    if not db.is_file():
        return None
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute("PRAGMA user_version").fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return int(row[0]) if row and isinstance(row[0], int) else None


def newest_ledger_copy(folder: Path) -> Path | None:
    try:
        names = sorted(p for p in folder.iterdir() if _COPY_NAME.fullmatch(p.name))
    except OSError:
        return None
    return names[-1] if names else None


# --- apresentação ------------------------------------------------------------------


def package_changes(old: Mapping[str, Any], new: Mapping[str, Any]) -> list[str]:
    """``nome antes -> depois``, com ``novo`` e ``removido`` para o que entra e sai."""
    lines: list[str] = []
    for name in sorted(set(old) | set(new)):
        before, after = old.get(name), new.get(name)
        if before == after:
            continue
        lines.append(f"{name} {before or 'novo'} -> {after or 'removido'}")
    return lines


def _hours(seconds: float) -> str:
    minutes = round(seconds / 60)
    return f"{minutes // 60}h{minutes % 60:02d}"


def describe_cost(rebuild: Rebuild) -> str:
    cost = rebuild.cost
    if not cost.measured:
        return "custo: não medido"
    parts: list[str] = []
    if cost.tempo_reconstrucao is not None:
        parts.append(_hours(cost.tempo_reconstrucao))
    if cost.memoria_pico_gb is not None:
        parts.append(f"pico {cost.memoria_pico_gb:g} GB".replace(".", ","))
    label = ", ".join(parts) or "sem números"
    return f"custo estimado: {label} (medido, {cost.parametros})"


def format_screen(
    before: str | None,
    after: str,
    changes: Sequence[str],
    total: int,
    rebuilds: Sequence[Rebuild],
) -> str:
    lines = [f"Atualização {before or '(nenhuma)'} -> {after}"]
    shown = ", ".join(changes) if changes else "nenhum"
    lines.append(f"Pacotes que mudam: {shown} ({len(changes)} de {total})")
    if rebuilds:
        lines.append("Fontes que pedem reconstrução (contrato do conversor):")
        width = max(len(r.source) for r in rebuilds)
        for r in rebuilds:
            lines.append(
                f"  {r.source:<{width}}  {'; '.join(r.changes)}    {describe_cost(r)}"
            )
        lines.append("Reconstrução só com confirmação.")
    return "\n".join(lines)


def _tree_size(folder: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(folder, followlinks=False):
        for name in files:
            with contextlib.suppress(OSError):
                total += os.lstat(os.path.join(root, name)).st_size
    return total


# --- sinais ------------------------------------------------------------------------


@contextlib.contextmanager
def _interruptible(enabled: bool) -> Iterator[None]:
    if not enabled or threading.current_thread() is not threading.main_thread():
        yield
        return

    def handler(signum: int, _frame: object) -> None:
        raise _Interrupted(signum)

    wanted = (signal.SIGINT, signal.SIGTERM)
    old = {sig: signal.signal(sig, handler) for sig in wanted}
    try:
        yield
    finally:
        for sig, previous in old.items():
            signal.signal(sig, previous)


# --- entrada -----------------------------------------------------------------------


def source_packages(cfg: RunnerConfig) -> list[str]:
    """Distribuição de cada fonte ligada: o campo ``pacote`` ou a tabela de fontes."""
    found: list[str] = []
    for sid, source in sorted(cfg.fontes.items()):
        if not source.ligada:
            continue
        found.append(source.pacote or resolve_source(sid).distribuicao)
    return found


def run_update(
    cfg: RunnerConfig, options: UpdateOptions, services: UpdateServices
) -> UpdateOutcome:
    """Executa ``update`` (ou ``update --voltar``) e devolve o código de saída."""
    folders = Folders.from_config(cfg)
    try:
        with _interruptible(services.handle_signals):
            try:
                folders.geracoes.mkdir(parents=True, exist_ok=True)
                with updating(folders.geracoes):
                    if options.rollback:
                        return _rollback(cfg, options, services, folders)
                    return _update(cfg, options, services, folders)
            except UpdateLockBusy as exc:
                raise _Exit(EXIT_BUSY, str(exc)) from exc
    except _Exit as stop:
        return UpdateOutcome(stop.code, stop.message)
    except _Interrupted as stop:
        return UpdateOutcome(128 + stop.signum, "atualização interrompida")


def _round_locks(services: UpdateServices, folders: Folders) -> RoundLock:
    return RoundLock(folders, sleep=services.sleep, clock=services.clock)


def _exclusive(
    services: UpdateServices, folders: Folders, wait: float | None
) -> HeldRoundLock:
    held = _round_locks(services, folders).acquire_exclusive(
        wait=wait or 0.0, step=services.step
    )
    if isinstance(held, Busy):
        detail = (
            "o prazo de espera acabou com rodada ainda em curso"
            if wait
            else "há rodada em curso; tente de novo depois ou use --esperar"
        )
        raise _Exit(EXIT_BUSY, detail)
    return held


def _in_use(folders: Folders) -> GenerationInfo | None:
    try:
        return read_current(folders.geracoes)
    except GenerationError:
        return None


# --- voltar ------------------------------------------------------------------------


def _refuse_older_schema(folders: Folders, generation: str, schema: object) -> None:
    """Recusa pôr em uso uma geração que entende um esquema menor que o do banco."""
    version = ledger_user_version(folders.ledger_db)
    if isinstance(schema, int) and version is not None and version > schema:
        copy = newest_ledger_copy(folders.ledger_copies)
        hint = (
            f"restaure a cópia {copy.name} (em {folders.ledger_copies}) antes"
            if copy
            else "não há cópia do ledger; restaure uma de antes da migração"
        )
        raise _Exit(
            EXIT_FAILED,
            f"a geração {generation} entende o esquema {schema} do ledger e o banco "
            f"está no {version}; {hint}",
        )


def _rollback(
    cfg: RunnerConfig,
    options: UpdateOptions,
    services: UpdateServices,
    folders: Folders,
) -> UpdateOutcome:
    base = folders.geracoes
    sweep_dead_mountings(base, proc=services.proc)
    target = rollback_target(base)
    if target is None:
        raise _Exit(EXIT_NO_TARGET, "não há geração anterior usável para onde voltar")
    info = read_generation(base, target)
    in_use = _in_use(folders)
    # O estado do build pode estar num contrato que a geração de destino não declara:
    # a volta pede a mesma confirmação do update.
    rebuilds = _rebuilds(folders, linked_sources(cfg.fontes), None, info.data)
    if rebuilds:
        old = in_use.data.get("pacotes", {}) if in_use else {}
        new = dict(info.data.get("pacotes", {}))
        services.out(
            format_screen(
                in_use.id if in_use else None,
                target,
                package_changes(old, new),
                len(new),
                rebuilds,
            )
        )
        _confirm(options, services)
    with _exclusive(services, folders, options.wait):
        _refuse_older_schema(folders, target, info.data.get("ledger_schema"))
        previous = current_id(base)
        now = services.now()
        for rebuild in rebuilds:
            write_rebuild_request(folders, rebuild.source, rebuild.request(now))
        try:
            rollback(base, services.now())
        except NoRollbackTarget as exc:
            raise _Exit(exc.exit_code, str(exc)) from exc
    return UpdateOutcome(
        EXIT_OK,
        f"Voltei de {previous or '(nenhuma)'} para {target}; "
        f"a geração {previous or '-'} continua no disco.",
        target,
    )


# --- atualizar ---------------------------------------------------------------------


def _obtain_lock(
    cfg: RunnerConfig,
    options: UpdateOptions,
    services: UpdateServices,
    in_use: GenerationInfo | None,
    tmp: Path,
) -> tuple[str, LockOrigin, LockInfo]:
    """O texto do lock, de onde veio e o que a validação leu dele."""
    uv = services.uv
    downloads = services.environ.get("UV_PYTHON_DOWNLOADS", "automatic") != "never"
    if options.lock:
        origin = fetch_lock(options.lock, tmp / lockfile.LOCK_NAME)
        text = (tmp / lockfile.LOCK_NAME).read_text(encoding="utf-8")
        return text, origin, validate_lock(text)
    python = resolve_python(
        uv,
        in_use=in_use.python if in_use else None,
        requested=cfg.indice.python,
        allow_download=downloads,
    )
    requirements = lock_requirements(source_packages(cfg))
    text = generate_lock(
        uv,
        python=python,
        requirements=requirements,
        index_base=cfg.indice.base,
        index_quantilica=cfg.indice.quantilica,
        workdir=tmp / "lock",
    )
    return text, index_origin(cfg.indice.quantilica), validate_lock(text)


def _update(
    cfg: RunnerConfig,
    options: UpdateOptions,
    services: UpdateServices,
    folders: Folders,
) -> UpdateOutcome:
    started = services.clock()
    base = folders.geracoes
    uv = services.uv
    if not options.dry_run:
        sweep_dead_mountings(base, proc=services.proc)
        # Recusa 1: rodada em curso, antes de criar qualquer pasta.
        probe = _round_locks(services, folders).acquire_exclusive(wait=0.0)
        if isinstance(probe, Busy):
            if not options.wait:
                raise _Exit(
                    EXIT_BUSY,
                    "há rodada em curso; tente de novo depois ou use --esperar",
                )
        else:
            probe.release()
    try:
        uv_version = require_uv(uv)
    except (LockError, UvFailed, OSError) as exc:
        raise _Exit(EXIT_FAILED, f"uv indisponível: {exc}") from exc
    in_use = _in_use(folders)
    try:
        with tempfile.TemporaryDirectory(prefix="quantilica-atualizacao-") as tmp:
            text, origin, info = _obtain_lock(cfg, options, services, in_use, Path(tmp))
            if is_current_lock(
                info, in_use.data if in_use else None, force=options.force
            ):
                return UpdateOutcome(
                    EXIT_OK,
                    "Nada a atualizar: o lock é o da geração em uso.",
                    in_use.id if in_use else None,
                )
            if options.lock:
                wanted = resolve_python(
                    uv,
                    requested=info.python,
                    allow_download=services.environ.get("UV_PYTHON_DOWNLOADS")
                    != "never",
                )
                if wanted != info.python:
                    raise lockfile.PythonMissing(info.python)
    except LockError as exc:
        raise _Exit(EXIT_FAILED, str(exc)) from exc
    now = services.now()
    gen_id = make_generation_id(info.sha256, now)
    old_packages: Mapping[str, Any] = in_use.data.get("pacotes", {}) if in_use else {}
    new_packages = dict(info.package_versions)
    changes = package_changes(old_packages, _normalized(new_packages))
    if options.dry_run:
        message = (
            f"Simulação: geração {gen_id}, Python {info.python}, "
            f"{len(changes)} de {len(new_packages)} pacotes mudam"
            + (f": {', '.join(changes)}" if changes else "")
        )
        return UpdateOutcome(EXIT_OK, message, gen_id)

    sources = linked_sources(cfg.fontes)
    try:
        new = begin_generation(base, gen_id)
    except OSError as exc:
        raise _Exit(
            EXIT_FAILED, f"não consegui criar a geração {gen_id}: {exc}"
        ) from exc
    with new:
        lock_file = new.path / lockfile.LOCK_NAME
        lock_file.write_text(text, encoding="utf-8")
        try:
            services.assemble(uv, info.python, new.path / "venv", lock_file)
        except (LockError, UvFailed, OSError) as exc:
            raise _Exit(EXIT_FAILED, f"a montagem falhou: {exc}") from exc
        report = services.check(new.path, info, sources, uv, environ=services.environ)
        if not report.ok:
            raise _Exit(
                EXIT_FAILED,
                f"A geração {gen_id} não passou nas conferências e foi removida:\n"
                + report.format(),
            )
        data = generation_info(
            generation_id=gen_id,
            created_at=now,
            lock=info,
            origin=origin,
            uv_version=uv_version,
            sources=sources,
            report=report,
        )
        rebuilds = _rebuilds(folders, sources, in_use, data)
        if in_use is not None and in_use.python != info.python:
            services.out(f"Python muda de {in_use.python} para {info.python}")
        services.out(
            format_screen(
                in_use.id if in_use else None,
                gen_id,
                changes,
                len(new_packages),
                rebuilds,
            )
        )
        if rebuilds:
            _confirm(options, services)
        if services.hooks.before_swap is not None:
            services.hooks.before_swap()
        with _exclusive(services, folders, options.wait):
            _refuse_older_schema(folders, gen_id, data.get("ledger_schema"))
            _copy_ledger(services, folders, in_use, data)
            # Autorização antes da troca: se o processo cair no meio, ela já vale.
            # É chaveada pelo par antes/depois, então é inofensiva sem a troca.
            for rebuild in rebuilds:
                write_rebuild_request(folders, rebuild.source, rebuild.request(now))
            finalize_generation(new, data)
            promote(base, gen_id, services.now(), before_rename=new.disarm)
            if services.hooks.after_swap is not None:
                services.hooks.after_swap()
    retention = apply_retention(base, keep=max(1, options.keep), proc=services.proc)
    elapsed = services.clock() - started
    return UpdateOutcome(
        EXIT_OK,
        _closing(gen_id, base / gen_id, elapsed, retention.removed, services),
        gen_id,
    )


def _normalized(packages: Mapping[str, str]) -> dict[str, str]:
    return {re.sub(r"[-_.]+", "-", k).lower(): v for k, v in packages.items()}


def _rebuilds(
    folders: Folders,
    sources: Sequence[LinkedSource],
    in_use: GenerationInfo | None,
    data: Mapping[str, Any],
) -> list[Rebuild]:
    converters = [s.id for s in sources if s.converts]
    before = previous_contracts(folders, converters, in_use.data if in_use else None)
    new_layout = data.get("layout_lake")
    after = snapshots_of(data.get("contratos"))
    if type(new_layout) is int and new_layout >= 1:
        after = {
            name: ContractSnapshot(snap.conversor, snap.datasets, new_layout)
            for name, snap in after.items()
        }
    else:
        after = {
            name: ContractSnapshot(snap.conversor, snap.datasets, before[name].layout)
            if name in before
            else snap
            for name, snap in after.items()
        }
    return diff_contracts(before, after, converters=converters)


def _confirm(options: UpdateOptions, services: UpdateServices) -> None:
    if options.yes:
        return
    if services.confirm is None:
        raise _Exit(
            EXIT_CONFIRMATION,
            "A atualização pede reconstrução e não há terminal para confirmar; "
            "nada foi trocado. Use --sim para confirmar.",
        )
    if not services.confirm("Confirma? [s/N]"):
        raise _Exit(EXIT_CONFIRMATION, "Reconstrução não confirmada; nada foi trocado.")


def _copy_ledger(
    services: UpdateServices,
    folders: Folders,
    in_use: GenerationInfo | None,
    data: Mapping[str, Any],
) -> None:
    """Cópia do banco antes da troca, só quando o esquema muda."""
    if in_use is None or not folders.ledger_db.is_file():
        return
    if in_use.data.get("ledger_schema") == data.get("ledger_schema"):
        return
    python = venv_python(in_use.path / "venv")
    try:
        if services.backup is not None:
            copy = services.backup(python, folders.ledger_db, folders.ledger_copies)
        else:
            copy = backup_ledger(
                python,
                folders.ledger_db,
                folders.ledger_copies,
                environ=services.environ,
                runner=services.runner,
            )
    except LockError as exc:
        raise _Exit(EXIT_FAILED, str(exc)) from exc
    services.out(f"Cópia do ledger antes da mudança de esquema: {copy.name}")


def _closing(
    gen_id: str,
    folder: Path,
    elapsed: float,
    removed: Sequence[str],
    services: UpdateServices,
) -> str:
    version = ""
    result = services.runner(
        [str(folder / "venv" / "bin" / "quantilica"), "--version"],
        clean_environment(services.environ),
        folder.parent,
        30.0,
        KILL_AFTER,
    )
    if result.returncode == 0 and result.stdout.strip():
        version = f"; {result.stdout.strip().splitlines()[0]}"
    size = _tree_size(folder) / 1_000_000
    gone = f"; removidas pela retenção: {', '.join(removed)}" if removed else ""
    return f"Geração {gen_id} em uso ({size:.0f} MB, {elapsed:.0f} s{version}){gone}"
