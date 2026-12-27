"""``quantilica runner status``: o retrato da instalação, só de leitura.

O ``status`` do executável instalado é uma casca: ele reexecuta o ``quantilica`` da
geração em uso (``--sem-geracao`` lá dentro) e repassa a saída. Só a geração abre o
ledger, porque só ela conhece o esquema do banco que grava; sem geração, o retrato sai
completo menos a seção do ledger e a do build. Nada aqui grava nas pastas, nas travas
nem no estado das rodadas, e a auditoria só lê. A única escrita é a de abrir o ledger
embutido, que garante o esquema atual do banco e a chave local.

O módulo é leve: o ledger é carregado por nome, dentro da função que o abre, para que
o ``--help`` da CLI e o ``status`` sem geração não importem o servidor embutido.
"""

from __future__ import annotations

import contextlib
import fcntl
import importlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from quantilica.runner.build import load_build_state, load_rebuild_request
from quantilica.runner.config import RunnerConfig
from quantilica.runner.contract_diff import (
    ContractError,
    ContractSnapshot,
    contract_changed,
    layout_changed,
)
from quantilica.runner.deposit import Deposit, DepositError, Recurso
from quantilica.runner.disk import free_bytes
from quantilica.runner.generations.current import (
    GenerationError,
    read_current,
    resolve_current,
)
from quantilica.runner.locks import is_same_process
from quantilica.runner.paths import Folders
from quantilica.runner.run.state import (
    ROUND_INTERRUPTED,
    ROUND_QUEUED,
    load_state,
)
from quantilica.runner.run.summary import read_summary

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIG = 78

#: Variáveis que fariam o ``quantilica`` da geração enxergar outro ambiente.
FOREIGN_ENV = ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT")
CONFIG_ENV = "QUANTILICA_RUNNER_CONFIG"
TIMER_PREFIX = "quantilica-runner@"
LIST_TIMERS_SECONDS = 10.0

STATE_IDLE = "ociosa"
STATE_RUNNING = "rodando"
STATE_QUEUED = "na fila"
STATE_INTERRUPTED = "interrompida"
STATE_REBUILD = "reconstrução pendente"


class StatusError(Exception):
    """Falha que o comando mostra e converte em código de saída."""

    def __init__(self, message: str, exit_code: int = EXIT_FAILED) -> None:
        super().__init__(message)
        self.exit_code = exit_code


class LedgerTooNew(StatusError):
    """O banco tem esquema mais novo que o desta geração."""

    def __init__(self, file_version: int, program_version: int) -> None:
        super().__init__(
            f"o ledger está no esquema {file_version} e esta geração conhece até o "
            f"{program_version}; nada foi lido nem gravado. Rode "
            "'quantilica runner update' para montar uma geração com o runner mais novo."
        )
        self.file_version = file_version
        self.program_version = program_version


# --- Dependências injetáveis ------------------------------------------------------


def _alive(pid: int, starttime: int | None) -> bool:
    if starttime is not None:
        return is_same_process(pid, starttime)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def list_timers(
    run: Callable[..., Any] = subprocess.run,
    which: Callable[[str], str | None] = shutil.which,
) -> dict[str, str] | None:
    """Próximo disparo por fonte, de ``systemctl --user list-timers`` (só leitura).

    Devolve ``None`` quando o ``systemctl`` não existe ou não responde: a próxima
    rodada vira ``?``.
    """
    exe = which("systemctl")
    if exe is None:
        return None
    try:
        done = run(
            [exe, "--user", "list-timers", "--all", "--output=json", "--no-pager"],
            capture_output=True,
            text=True,
            timeout=LIST_TIMERS_SECONDS,
            check=False,
        )
        rows = json.loads(done.stdout)
    except (OSError, ValueError, subprocess.SubprocessError):
        return None
    if done.returncode != 0 or not isinstance(rows, list):
        return None
    found: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        unit = row.get("unit")
        moment = row.get("next")
        if (
            not isinstance(unit, str)
            or not unit.startswith(TIMER_PREFIX)
            or not unit.endswith(".timer")
            or not isinstance(moment, int)
            or moment <= 0
        ):
            continue
        source = unit[len(TIMER_PREFIX) : -len(".timer")]
        found[source] = _utc(moment / 1_000_000)
    return found


class LedgerOlder(StatusError):
    """O banco tem esquema mais velho que o desta geração: só uma rodada o migra."""

    def __init__(self, file_version: int, program_version: int) -> None:
        super().__init__(
            f"o ledger está no esquema {file_version} e esta geração usa o "
            f"{program_version}; o status não migra o banco, a próxima rodada o faz."
        )


def _file_schema(path: Path) -> int | None:
    """``user_version`` do banco, aberto só para leitura; ``None`` se não dá."""
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute("PRAGMA user_version").fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return row[0] if row and isinstance(row[0], int) else None


def open_ledger(cfg: RunnerConfig, folders: Folders) -> Any:
    """Abre o ledger embutido da instalação (só a geração faz isto).

    Um banco de esquema diferente do da geração não é aberto: abrir migraria o
    arquivo e tiraria a volta barata para a geração anterior.
    """
    api = importlib.import_module("quantilica.runner.ledgerapi")
    errors = importlib.import_module("quantilica.runner.ledger.errors")
    schema = importlib.import_module("quantilica.runner.ledger.schema")
    found = _file_schema(folders.ledger_db)
    if found is not None:
        if found > schema.SCHEMA_VERSION:
            raise LedgerTooNew(found, schema.SCHEMA_VERSION)
        if found < schema.SCHEMA_VERSION:
            raise LedgerOlder(found, schema.SCHEMA_VERSION)
    try:
        return api.EmbeddedLedgerAccess.open(cfg, folders)
    except errors.SchemaTooNew as error:
        raise LedgerTooNew(error.file_version, error.program_version) from error


@dataclass
class StatusDeps:
    """O que um teste troca: relógio, medidas, processos e o ledger."""

    now: Callable[[], float] = time.time
    free: Callable[[Path], int | None] = free_bytes
    alive: Callable[[int, int | None], bool] = _alive
    timers: Callable[[], dict[str, str] | None] = list_timers
    ledger: Callable[[RunnerConfig, Folders], Any] = open_ledger
    extra: dict[str, Any] = field(default_factory=dict)


# --- Leitura ----------------------------------------------------------------------


def _utc(moment: float) -> str:
    return datetime.fromtimestamp(moment, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _current_generation(folders: Folders) -> str | None:
    try:
        return resolve_current(folders.geracoes).id
    except GenerationError:
        return None


def _last_summary(folders: Folders, source: str) -> dict[str, Any] | None:
    folder = folders.summaries(source)
    try:
        files = sorted(folder.glob("*.json"), key=lambda p: p.stat().st_mtime)
    except OSError:
        return None
    for path in reversed(files):
        data = read_summary(path)
        if data is not None:
            return data
    return None


def _last_run(summary: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if summary is None:
        return None
    return {
        "run_uid": summary.get("run_uid"),
        "resultado": summary.get("resultado"),
        "exit_code": summary.get("exit_code"),
        "duracao_segundos": summary.get("duracao_segundos"),
        "terminada_em": summary.get("terminada_em"),
    }


def _round_of(
    folders: Folders, source: str, deps: StatusDeps
) -> tuple[dict[str, Any] | None, bool]:
    """O ``ativa.json`` da fonte e se o processo que o gravou ainda vive."""
    data = load_state(folders.active_round(source))
    if data is None:
        return None, False
    pid = data.get("pid")
    starttime = data.get("starttime")
    alive = isinstance(pid, int) and deps.alive(
        pid, starttime if isinstance(starttime, int) else None
    )
    return data, alive


def _source_state(
    active: Mapping[str, Any] | None, alive: bool, rebuild_pending: bool
) -> str:
    if active is not None and alive and active.get("estado") != ROUND_INTERRUPTED:
        return STATE_QUEUED if active.get("estado") == ROUND_QUEUED else STATE_RUNNING
    if rebuild_pending:
        return STATE_REBUILD
    if active is not None:
        # Estado "interrompida", ou processo que morreu sem fechar a rodada.
        return STATE_INTERRUPTED
    return STATE_IDLE


def _build_block(folders: Folders, source: str) -> dict[str, Any] | None:
    try:
        state = load_build_state(folders, source)
    except ValueError:
        return {"ilegivel": True}
    if state is None:
        return None
    return {
        "concluido_em": state.concluido_em,
        "verificado_em": state.verificado_em,
        "pendentes": state.pendentes,
        "arquivos": state.arquivos,
        "bytes": state.bytes,
    }


def _declared_snapshot(folders: Folders, source: str) -> ContractSnapshot | None:
    """O contrato que a geração em uso declara para a fonte (com o layout do lake)."""
    try:
        data = read_current(folders.geracoes).data
    except GenerationError:
        return None
    declared = (data.get("contratos") or {}).get(source)
    layout = data.get("layout_lake")
    if not isinstance(declared, Mapping):
        return None
    try:
        return ContractSnapshot.from_contratos(
            {k: declared[k] for k in ("conversor", "datasets") if k in declared},
            layout if type(layout) is int and layout >= 1 else 1,
        )
    except ContractError:
        return None


def _rebuild_pending(folders: Folders, source: str) -> bool:
    request = load_rebuild_request(folders, source)
    if request is not None and not request.autorizada:
        return True
    try:
        state = load_build_state(folders, source)
    except ValueError:
        return False
    declared = _declared_snapshot(folders, source)
    if state is None or declared is None:
        return False
    before = state.snapshot
    if not (contract_changed(before, declared) or layout_changed(before, declared)):
        return False
    return request is None or not request.authorizes(before, declared)


def _update_in_progress(folders: Folders) -> bool:
    """Uma troca de geração segura ``rodada.lock`` exclusivo."""
    try:
        fd = os.open(folders.round_lock, os.O_RDONLY | os.O_CLOEXEC)
    except OSError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError:
            return True
        return False
    finally:
        os.close(fd)


def _ledger_block(
    cfg: RunnerConfig,
    folders: Folders,
    deps: StatusDeps,
    *,
    audit: bool,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Seção do ledger e, com ``audit``, a auditoria do depósito por fonte."""
    block: dict[str, Any] = {"existe": folders.ledger_db.exists()}
    audits: dict[str, Any] = {}
    if not block["existe"]:
        return block, audits
    try:
        block["bytes"] = folders.ledger_db.stat().st_size
    except OSError:
        block["bytes"] = None
    access = deps.ledger(cfg, folders)
    vigentes: dict[str, int] = {}
    try:
        for source in sorted(cfg.fontes):
            listing = access.current(source)
            vigentes[source] = len(listing.items)
            if audit:
                audits[source] = _audit_source(cfg, folders, source, listing.items)
    finally:
        access.close()
    block["vigentes"] = vigentes
    return block, audits


def _known_sizes(deposit: Deposit, items: Sequence[Any]) -> dict[str, int]:
    """``sha256 -> tamanho`` das vigentes; sem tamanho no ledger, vale o do objeto."""
    known: dict[str, int] = {}
    for item in items:
        size = item.size_bytes
        if size is None:
            try:
                size = os.stat(deposit.object_path(item.path, item.sha256)).st_size
            except (OSError, DepositError):
                size = 0
        known[item.sha256] = size
    return known


def _audit_source(
    cfg: RunnerConfig, folders: Folders, source: str, items: Sequence[Any]
) -> dict[str, Any]:
    deposit = Deposit(folders.bruto, cast(Recurso, cfg.dados.recurso_deposito))
    result = deposit.audit(source, _known_sizes(deposit, items), repair=False)
    return {
        "objetos": result.objects,
        "bytes": result.bytes,
        "orfaos": result.orphans,
        "orfaos_bytes": result.orphan_bytes,
        "adulterados": len(result.tampered),
    }


def collect_status(
    cfg: RunnerConfig,
    config_path: Path | None,
    *,
    with_generation: bool,
    audit: bool = False,
    deps: StatusDeps | None = None,
) -> dict[str, Any]:
    """O retrato como dicionário (é o que ``--json`` imprime).

    ``with_generation`` diz se este processo é a geração em uso: só então o ledger e o
    build entram. Sem ela, essas duas seções ficam ausentes (``None``).
    """
    deps = deps or StatusDeps()
    folders = Folders.from_config(cfg)
    timers = deps.timers()
    holders: list[dict[str, Any]] = []
    sources: dict[str, Any] = {}
    for sid in sorted(cfg.fontes):
        source_cfg = cfg.fontes[sid]
        active, alive = _round_of(folders, sid, deps)
        if active is not None and alive:
            holders.append(
                {"fonte": sid, "pid": active.get("pid"), "run_uid": active["run_uid"]}
            )
        entry: dict[str, Any] = {
            "papeis": list(source_cfg.papel),
            "ligada": source_cfg.ligada,
            "estado": _source_state(active, alive, _rebuild_pending(folders, sid)),
            "ultima": _last_run(_last_summary(folders, sid)),
            "proxima": "?" if timers is None else timers.get(sid, "?"),
        }
        entry["build"] = _build_block(folders, sid) if with_generation else None
        sources[sid] = entry
    update = _update_in_progress(folders)
    data: dict[str, Any] = {
        "config": None if config_path is None else str(config_path),
        "host": cfg.host.id,
        "geracao": _current_generation(folders),
        "rodada_lock": {"rodadas": holders, "troca_de_geracao": update},
        "fontes": sources,
        "espaco": {
            "bruto": deps.free(folders.bruto),
            "lake": deps.free(folders.lake),
        },
        "ledger": None,
        "auditoria": None,
    }
    if with_generation:
        block, audits = _ledger_block(cfg, folders, deps, audit=audit)
        data["ledger"] = block
        if audit:
            data["auditoria"] = audits
    return data


# --- Texto ------------------------------------------------------------------------


def human_bytes(value: int | None) -> str:
    if value is None:
        return "?"
    size = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if size < 1024 or unit == "TiB":
            return f"{int(size)} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{value} B"


def _duration_text(seconds: object) -> str:
    if not isinstance(seconds, (int, float)):
        return "?"
    total = int(seconds)
    hours, rest = divmod(total, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours}h{minutes:02d}min"
    if minutes:
        return f"{minutes}min{secs:02d}s"
    return f"{secs}s"


def _source_lines(sid: str, entry: Mapping[str, Any]) -> list[str]:
    papeis = ",".join(entry["papeis"])
    ligada = "ligada" if entry["ligada"] else "desligada"
    lines = [f"{sid} ({papeis}; {ligada}): {entry['estado']}"]
    last = entry["ultima"]
    if last is None:
        lines.append("  última rodada: nenhuma")
    else:
        lines.append(
            f"  última rodada: {last['resultado']} em {last['terminada_em']} "
            f"({_duration_text(last['duracao_segundos'])})"
        )
    lines.append(f"  próxima: {entry['proxima']}")
    build = entry.get("build")
    if build is not None:
        if build.get("ilegivel"):
            lines.append("  último build: estado ilegível")
        else:
            lines.append(
                f"  último build: {build['concluido_em']} "
                f"({build['pendentes']} pendentes)"
            )
    return lines


def render(data: Mapping[str, Any]) -> str:
    """O retrato em texto."""
    lines = [
        f"host: {data['host']}",
        f"configuração: {data['config'] or '?'}",
        f"geração em uso: {data['geracao'] or 'nenhuma'}",
    ]
    lock = data["rodada_lock"]
    holders = [f"{h['fonte']} (pid {h['pid']})" for h in lock["rodadas"]]
    if lock["troca_de_geracao"]:
        holders.append("troca de geração")
    lines.append("rodada.lock: " + (", ".join(holders) if holders else "livre"))
    lines.append("")
    for sid, entry in data["fontes"].items():
        lines.extend(_source_lines(sid, entry))
    lines.append("")
    space = data["espaco"]
    lines.append(
        f"espaço livre: bruto {human_bytes(space['bruto'])}, "
        f"lake {human_bytes(space['lake'])}"
    )
    ledger = data["ledger"]
    if ledger is None:
        lines.append("ledger: omitido (sem geração em uso)")
    elif not ledger["existe"]:
        lines.append("ledger: ainda não criado")
    else:
        counts = ", ".join(f"{s} {n}" for s, n in ledger["vigentes"].items())
        lines.append(
            f"ledger: {human_bytes(ledger.get('bytes'))}; vigentes: {counts or '-'}"
        )
    audits = data.get("auditoria")
    if audits is not None:
        lines.append("auditoria do depósito:")
        for sid, item in audits.items():
            lines.append(
                f"  {sid}: {item['objetos']} objetos, {human_bytes(item['bytes'])}, "
                f"{item['orfaos']} sem versão no ledger "
                f"({human_bytes(item['orfaos_bytes'])}), "
                f"{item['adulterados']} adulterados"
            )
    return "\n".join(lines) + "\n"


# --- Delegação à geração ------------------------------------------------------------


@dataclass(frozen=True)
class Placement:
    """Onde o ``status`` roda: aqui (com ou sem ledger) ou no executável da geração."""

    where: str  # "aqui", "aqui-sem-geracao" ou "geracao"
    executable: Path | None = None


def place_status(
    cfg: RunnerConfig, *, sem_geracao: bool, prefix: Path | None = None
) -> Placement:
    """Decide onde rodar.

    ``--sem-geracao`` roda aqui com tudo (é o que a casca passa à geração). Sem a
    opção: sem geração em uso o retrato sai parcial; se este processo já é o da
    geração, roda aqui; senão, delega ao executável dela.
    """
    if sem_geracao:
        return Placement("aqui")
    folders = Folders.from_config(cfg)
    try:
        current = resolve_current(folders.geracoes)
    except GenerationError:
        return Placement("aqui-sem-geracao")
    venv = current.path / "venv"
    here = Path(sys.prefix if prefix is None else prefix)
    try:
        if venv.resolve() == here.resolve():
            return Placement("aqui")
    except OSError:
        pass
    executable = venv / "bin" / "quantilica"
    if not executable.exists():
        return Placement("aqui-sem-geracao")
    return Placement("geracao", executable)


def clean_environment(
    environ: Mapping[str, str], config_path: Path | None
) -> dict[str, str]:
    env = {k: v for k, v in environ.items() if k not in FOREIGN_ENV}
    if config_path is not None:
        env[CONFIG_ENV] = str(config_path)
    return env


def delegate(
    executable: Path,
    args: Sequence[str],
    *,
    config_path: Path | None,
    environ: Mapping[str, str] | None = None,
    run: Callable[..., Any] = subprocess.run,
) -> int | None:
    """Roda ``executable runner status --sem-geracao ...`` e devolve o código.

    ``None`` quando o executável não pôde ser iniciado: quem chama cai no retrato
    parcial.
    """
    command = [str(executable), "runner", "status", "--sem-geracao", *args]
    if config_path is not None:
        command += ["--config", str(config_path)]
    env = clean_environment(os.environ if environ is None else environ, config_path)
    with contextlib.suppress(OSError):
        return int(run(command, env=env, check=False).returncode)
    return None
