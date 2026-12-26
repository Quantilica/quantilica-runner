"""Resumo da rodada, histórico e retenção de logs.

O resumo de cada rodada vai para ``estado/rodadas/<fonte>/resumos/<run_uid>.json``
por substituição atômica, e um extrato dele vira uma linha de
``estado/historico.jsonl``, que gira por ano e por tamanho sob ``flock``.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantilica.runner.failure import flock_wait
from quantilica.runner.paths import Folders
from quantilica.runner.run import exitcodes

SUMMARY_VERSION = 1
MAX_ERRORS = 20
MAX_ERROR_CHARS = 300
HISTORY_MAX_BYTES = 5 * 1024 * 1024
SUMMARY_KEEP_DAYS = 90
FAILURE_LOG_KEEP_DAYS = 30
DAY = 86400.0

#: Campos do resumo que vão para a linha do histórico.
HISTORY_FIELDS = (
    "run_uid",
    "fonte",
    "host_id",
    "geracao",
    "resultado",
    "exit_code",
    "sinal",
    "classe",
    "iniciada_em",
    "terminada_em",
    "duracao_segundos",
    "tentativa",
    "retomada",
)


def utc_text(moment: float | datetime) -> str:
    """``AAAA-MM-DDTHH:MM:SSZ`` em UTC; número é segundos desde a época."""
    if not isinstance(moment, datetime):
        moment = datetime.fromtimestamp(moment, UTC)
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def limit_errors(errors: Sequence[str]) -> tuple[list[str], bool]:
    """Até 20 erros de 300 caracteres; devolve também se algo foi cortado."""
    kept = [str(e)[:MAX_ERROR_CHARS] for e in errors[:MAX_ERRORS]]
    truncated = len(errors) > MAX_ERRORS or any(
        len(str(e)) > MAX_ERROR_CHARS for e in errors[:MAX_ERRORS]
    )
    return kept, truncated


def collection_block(
    *, total: int, ok: int, falhas: int, bytes: int, erros: Sequence[str] = ()
) -> dict[str, Any]:
    """Bloco ``coleta`` do resumo, com a lista de erros limitada."""
    kept, truncated = limit_errors(erros)
    return {
        "total": total,
        "ok": ok,
        "falhas": falhas,
        "bytes": bytes,
        "erros": kept,
        "erros_truncados": truncated,
    }


@dataclass
class Summary:
    """Resumo de uma rodada; ``to_dict`` dá o JSON na ordem dos campos."""

    run_uid: str
    fonte: str
    host_id: str
    geracao: str | None
    runner: str
    papeis: list[str]
    resultado: str
    exit_code: int
    iniciada_em: str
    terminada_em: str
    sinal: int | None = None
    classe: str | None = None
    fila_segundos: float = 0.0
    duracao_segundos: float = 0.0
    pool: str | None = None
    modo_de_plano: str | None = None
    retomada: bool = False
    tentativa: int = 1
    etapas: dict[str, dict[str, Any]] = field(default_factory=dict)
    coleta: dict[str, Any] | None = None
    registro: dict[str, Any] | None = None
    visao: dict[str, Any] | None = None
    build: dict[str, Any] | None = None
    recursos: dict[str, Any] = field(default_factory=dict)
    degradacoes: list[str] = field(default_factory=list)
    repeticao: dict[str, Any] = field(
        default_factory=lambda: {"origem": None, "proxima": None}
    )
    log: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "versao": SUMMARY_VERSION,
            "run_uid": self.run_uid,
            "fonte": self.fonte,
            "host_id": self.host_id,
            "geracao": self.geracao,
            "runner": self.runner,
            "papeis": list(self.papeis),
            "resultado": self.resultado,
            "exit_code": self.exit_code,
            "sinal": self.sinal,
            "classe": self.classe,
            "iniciada_em": self.iniciada_em,
            "terminada_em": self.terminada_em,
            "fila_segundos": self.fila_segundos,
            "duracao_segundos": self.duracao_segundos,
            "pool": self.pool,
            "modo_de_plano": self.modo_de_plano,
            "retomada": self.retomada,
            "tentativa": self.tentativa,
            "etapas": self.etapas,
            "coleta": self.coleta,
            "registro": self.registro,
            "visao": self.visao,
            "build": self.build,
            "recursos": self.recursos,
            "degradacoes": list(self.degradacoes),
            "repeticao": self.repeticao,
            "log": self.log,
        }

    def history_line(self) -> dict[str, Any]:
        data = self.to_dict()
        return {name: data[name] for name in HISTORY_FIELDS}


def with_result(summary: Summary, exit_code: int, resultado: str | None = None) -> None:
    """Fixa ``exit_code`` e o ``resultado`` (o padrão do código, se não vier)."""
    summary.exit_code = exit_code
    summary.resultado = resultado or exitcodes.result_of(exit_code)


def write_json_atomic(path: Path, data: Mapping[str, Any]) -> None:
    """Grava ``data`` em ``path`` por substituição atômica (``fsync`` antes)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def write_summary(folders: Folders, summary: Summary) -> Path:
    """Grava o resumo da rodada e devolve o caminho."""
    path = folders.summaries(summary.fonte) / f"{summary.run_uid}.json"
    write_json_atomic(path, summary.to_dict())
    return path


def read_summary(path: Path) -> dict[str, Any] | None:
    """Lê um resumo; arquivo ausente ou corrompido vale ``None``."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


# --- Histórico -----------------------------------------------------------------------


def _rotated_name(history: Path, year: int, number: int | None) -> Path:
    stem = f"{history.stem}-{year}" + (f"-{number}" if number is not None else "")
    return history.with_name(stem + history.suffix)


def _rotate_history(history: Path, now: float, max_bytes: int) -> None:
    try:
        stat = history.stat()
    except FileNotFoundError:
        return
    if stat.st_size == 0:
        return
    file_year = datetime.fromtimestamp(stat.st_mtime, UTC).year
    this_year = datetime.fromtimestamp(now, UTC).year
    if file_year == this_year and stat.st_size < max_bytes:
        return
    target = _rotated_name(history, file_year, None)
    number = 1
    while target.exists():
        number += 1
        target = _rotated_name(history, file_year, number)
    os.replace(history, target)


def append_history(
    folders: Folders,
    summary: Summary,
    *,
    now: float | None = None,
    max_bytes: int = HISTORY_MAX_BYTES,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Acrescenta uma linha ao ``historico.jsonl`` (gira por ano e por tamanho)."""
    history = folders.history
    stamp = time.time() if now is None else now
    line = json.dumps(summary.history_line(), ensure_ascii=False, separators=(",", ":"))
    lock = history.with_name(history.name + ".lock")
    with flock_wait(lock, clock=clock, sleep=sleep):
        _rotate_history(history, stamp, max_bytes)
        with history.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
            handle.flush()
            os.fsync(handle.fileno())


def record(folders: Folders, summary: Summary, *, now: float | None = None) -> Path:
    """Grava o resumo e a linha do histórico."""
    path = write_summary(folders, summary)
    append_history(folders, summary, now=now)
    return path


# --- Logs e retenção -----------------------------------------------------------------


def finish_log(
    folders: Folders, summary: Summary, log_path: Path | None
) -> Path | None:
    """Destino do log da rodada concluída.

    ``ok`` com exit 0 apaga o log; qualquer outro resultado o move para
    ``logs/falhas/``. Atualiza ``summary.log`` e devolve o novo caminho (ou ``None``).
    """
    if log_path is None:
        return None
    if summary.resultado == "ok" and summary.exit_code == 0:
        with contextlib.suppress(FileNotFoundError):
            log_path.unlink()
        summary.log = None
        return None
    if not log_path.exists():
        return None
    folders.failure_logs.mkdir(parents=True, exist_ok=True)
    target = folders.failure_logs / f"{summary.fonte}_{summary.run_uid}.log"
    try:
        os.replace(log_path, target)
    except OSError:
        shutil.move(log_path, target)
    summary.log = str(target)
    return target


def _drop_older(folder: Path, pattern: str, cutoff: float) -> int:
    removed = 0
    if not folder.is_dir():
        return 0
    for path in folder.glob(pattern):
        try:
            if path.is_file() and path.stat().st_mtime < cutoff:
                path.unlink()
                removed += 1
        except OSError:
            continue
    return removed


def apply_retention(
    folders: Folders,
    sources: Sequence[str],
    *,
    now: float | None = None,
    summary_days: int = SUMMARY_KEEP_DAYS,
    log_days: int = FAILURE_LOG_KEEP_DAYS,
) -> dict[str, int]:
    """Apaga resumos de mais de 90 dias e logs de falha de mais de 30."""
    stamp = time.time() if now is None else now
    summaries = sum(
        _drop_older(folders.summaries(s), "*.json", stamp - summary_days * DAY)
        for s in sources
    )
    logs = _drop_older(folders.failure_logs, "*.log", stamp - log_days * DAY)
    return {"resumos": summaries, "logs": logs}
