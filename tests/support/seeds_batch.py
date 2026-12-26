"""Sementes do plano e da gravação do lote.

Criam estados que o servidor não cria sozinho (objeto sobrescrito, objeto de local
desconhecido), por SQL direto, para os testes poderem exercitar as decisões de
``batch/plan``.
"""

from __future__ import annotations

import sqlite3

from support import factories


def seed_overwritten_object(
    conn: sqlite3.Connection,
    *,
    original_path: str = "fonte/dado.csv",
    first: str | None = None,
    second: str | None = None,
) -> tuple[str, str]:
    """O conteúdo ``first`` foi escrito em ``original_path`` e depois sobrescrito por
    ``second`` no mesmo caminho físico. Devolve ``(first, second)``.

    A versão de ``first`` continua verificada, mas o objeto dela não existe mais.
    """
    first = first or factories.sha_of(f"primeiro-{original_path}")
    second = second or factories.sha_of(f"segundo-{original_path}")
    factories.seed_artifact(
        conn, sha256=first, gdrive_path=original_path, gdrive_verified_at=factories.TS
    )
    factories.seed_version(
        conn,
        original_path=original_path,
        sha256=first,
        verified=True,
        gdrive_path=original_path,
        source_id=original_path.split("/", 1)[0],
    )
    factories.seed_artifact(
        conn, sha256=second, gdrive_path=original_path, gdrive_verified_at=factories.TS
    )
    factories.seed_version(
        conn,
        original_path=original_path,
        sha256=second,
        verified=True,
        gdrive_path=original_path,
        source_id=original_path.split("/", 1)[0],
    )
    return first, second


def seed_unknown_object_path(
    conn: sqlite3.Connection,
    *,
    original_path: str = "fonte/carregado.csv",
    sha256: str | None = None,
) -> str:
    """Versão verificada sem ``gdrive_path`` (ledger carregado: não se sabe onde o
    objeto está). Devolve o SHA-256."""
    sha256 = sha256 or factories.sha_of(f"carregado-{original_path}")
    factories.seed_version(
        conn,
        original_path=original_path,
        sha256=sha256,
        verified=True,
        gdrive_path=None,
        source_id=original_path.split("/", 1)[0],
    )
    return sha256
