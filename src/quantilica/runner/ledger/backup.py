"""Cópia de segurança do ledger, rotação e checkpoint do WAL.

``backup`` usa a API de backup do SQLite em uma etapa: copiar por partes reinicia
enquanto outra conexão grava. A cópia vale um instantâneo consistente, é conferida
com ``PRAGMA quick_check`` e entra no lugar por ``os.replace``, de modo que nunca
existe uma cópia pela metade com o nome final. Segurar o instantâneo impede o WAL de
recomeçar enquanto dura, por isso a função não roda sozinha: quem agenda evita
rajadas.
"""

from __future__ import annotations

import contextlib
import os
import re
import sqlite3
from datetime import UTC
from pathlib import Path

from . import db
from .clock import Clock, SystemClock

_NAME = re.compile(r"ledger-\d{8}T\d{6}\.db")
_TMP_PREFIX = ".ledger-copia-"


class BackupError(RuntimeError):
    """A cópia não passou na conferência; nada foi deixado no destino."""


def _fsync(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_dir(path: Path) -> None:
    with contextlib.suppress(OSError):  # alguns sistemas de arquivos não permitem
        _fsync(path)


def copies(dest_dir: str | Path) -> list[Path]:
    """Cópias existentes em ``dest_dir``, da mais antiga para a mais nova."""
    folder = Path(dest_dir)
    if not folder.is_dir():
        return []
    return sorted(p for p in folder.iterdir() if _NAME.fullmatch(p.name))


def backup(
    db_path: str | Path,
    dest_dir: str | Path,
    keep: int = 3,
    *,
    clock: Clock | None = None,
) -> Path:
    """Copia o ledger para ``dest_dir/ledger-AAAAMMDDTHHMMSS.db`` e gira as cópias.

    Mantém as ``keep`` cópias mais novas (pelo nome, que é a hora em UTC). Devolve o
    caminho da cópia nova. Se a conferência falhar, levanta ``BackupError`` e apaga o
    temporário; as cópias anteriores ficam como estavam.
    """
    if keep < 1:
        raise ValueError("keep precisa ser pelo menos 1")
    folder = Path(dest_dir)
    folder.mkdir(parents=True, exist_ok=True)
    when = (clock or SystemClock()).now()
    stamp = when.astimezone(UTC).strftime("%Y%m%dT%H%M%S")
    final = folder / f"ledger-{stamp}.db"
    temp = folder / f"{_TMP_PREFIX}{os.getpid()}-{final.name}.tmp"
    source = db.connect(str(db_path))
    try:
        copy = sqlite3.connect(temp, isolation_level=None)
        try:
            source.backup(copy, pages=-1)
            checked = copy.execute("PRAGMA quick_check").fetchall()
            if checked != [("ok",)]:
                raise BackupError(f"a cópia falhou na conferência: {checked[:3]}")
            # Arquivo único e sem -wal: a cópia pode ser movida sozinha.
            copy.execute("PRAGMA journal_mode=DELETE")
        finally:
            copy.close()
        _fsync(temp)
        os.replace(temp, final)
        _fsync_dir(folder)
    except BaseException:
        with contextlib.suppress(OSError):
            temp.unlink()
        raise
    finally:
        source.close()
    for old in copies(folder)[:-keep]:
        with contextlib.suppress(OSError):
            old.unlink()
    return final


def checkpoint_truncate(db_path: str | Path) -> tuple[int, int, int]:
    """``PRAGMA wal_checkpoint(TRUNCATE)``: ``(busy, páginas no WAL, páginas levadas)``.

    Para quando o ledger está ocioso. ``busy`` vem 1 se algum escritor ou leitor
    impediu o esvaziamento do arquivo (medido: sob gravação contínua sempre vem 1).
    """
    conn = db.connect(str(db_path))
    try:
        busy, logged, done = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    finally:
        conn.close()
    return int(busy), int(logged), int(done)
