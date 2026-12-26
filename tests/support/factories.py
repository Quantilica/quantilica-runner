"""Sementes genéricas (``seed_*``) por SQL direto sobre o esquema da versão 1.

Cada função recebe a conexão, grava uma linha e devolve o que o teste precisa
para referenciá-la. Os pacotes seguintes só usam este arquivo; o que for
específico de um assunto (lote, volume, política) vive em módulos próprios.
Nada aqui valida regra de negócio: é de propósito, para os testes poderem criar
estados que o servidor não criaria.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from quantilica.runner.ledger import clock, db

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
TS = clock.to_db(T0)


def sha_of(text: str) -> str:
    """SHA-256 em hexadecimal de um texto (conteúdo sintético dos testes)."""
    return hashlib.sha256(text.encode()).hexdigest()


def seed_key(
    conn: sqlite3.Connection,
    *,
    key_id: str = "aaaa0001",
    name: str = "host-teste",
    secret: str = "segredo-de-teste",
    policy: bool = False,
    collect: tuple[str, ...] = (),
    convert: tuple[str, ...] = (),
    revoked_at: str | None = None,
) -> str:
    """Chave de host com o hash do segredo e as fontes de coleta e conversão."""
    conn.execute(
        "INSERT INTO host_key (id, name, secret_hash, policy, created_at, revoked_at)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        (key_id, name, sha_of(secret), int(policy), TS, revoked_at),
    )
    active = 0 if revoked_at else 1
    for role, sources in (("collect", collect), ("convert", convert)):
        for source_id in sources:
            conn.execute(
                "INSERT INTO host_key_source (key_id, source_id, role, active)"
                " VALUES (?, ?, ?, ?)",
                (key_id, source_id, role, active),
            )
    return key_id


def seed_run(
    conn: sqlite3.Connection,
    *,
    run_uid: str | None = None,
    fetcher: str = "fetcher-teste",
    command: str = "coletar",
    slug: str = "",
    status: str = "running",
    started_at: str = TS,
    key_id: str | None = None,
    details: dict | None = None,
) -> int:
    """Execução; devolve o ``id`` numérico."""
    cursor = conn.execute(
        "INSERT INTO fetch_run (run_uid, fetcher, command, slug, started_at, status,"
        " details, received_at, key_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            run_uid or str(uuid.uuid4()),
            fetcher,
            command,
            slug,
            started_at,
            status,
            None if details is None else json.dumps(details),
            TS,
            key_id,
        ),
    )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def seed_artifact(
    conn: sqlite3.Connection,
    *,
    sha256: str | None = None,
    size_bytes: int = 10,
    gdrive_path: str | None = None,
    ext: str | None = None,
    fingerprint: dict | None = None,
    source_meta: dict | None = None,
    first_seen_at: str = TS,
    last_seen_at: str = TS,
    ref_count: int = 1,
    gdrive_verified_at: str | None = None,
) -> str:
    """Artefato por conteúdo; devolve o SHA-256."""
    sha256 = sha256 or sha_of(f"conteudo-{uuid.uuid4()}")
    conn.execute(
        "INSERT INTO artifact (sha256, size_bytes, gdrive_path, ext, fingerprint,"
        " source_meta, first_seen_at, last_seen_at, ref_count, gdrive_verified_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            sha256,
            size_bytes,
            gdrive_path,
            ext,
            None if fingerprint is None else json.dumps(fingerprint),
            None if source_meta is None else json.dumps(source_meta),
            first_seen_at,
            last_seen_at,
            ref_count,
            gdrive_verified_at,
        ),
    )
    return sha256


def seed_version(
    conn: sqlite3.Connection,
    *,
    original_path: str = "fonte/arquivo.csv",
    sha256: str | None = None,
    event_id: str | None = None,
    observed_at: str = TS,
    run_id: int | None = None,
    source_id: str = "fonte",
    dataset_id: str = "",
    verified: bool = False,
    outcome: str = "inserted",
    gdrive_path: str | None = None,
    manifest: dict | None = None,
    reobserved_at: str | None = None,
    reobserved_seq: int | None = None,
    key_id: str | None = None,
    url: str = "",
) -> int:
    """Versão de arquivo; cria o artefato se ``sha256`` ainda não existe."""
    if sha256 is None:
        sha256 = seed_artifact(conn)
    elif (
        conn.execute("SELECT 1 FROM artifact WHERE sha256 = ?", (sha256,)).fetchone()
        is None
    ):
        seed_artifact(conn, sha256=sha256)
    cursor = conn.execute(
        "INSERT INTO file_version (event_id, observed_at, sha256, run_id, source_id,"
        " dataset_id, original_path, url, manifest, verified, outcome, gdrive_path,"
        " reobserved_at, reobserved_seq, created_at, key_id)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            event_id or str(uuid.uuid4()),
            observed_at,
            sha256,
            run_id,
            source_id,
            dataset_id,
            original_path,
            url,
            None if manifest is None else json.dumps(manifest),
            int(verified),
            outcome,
            gdrive_path,
            reobserved_at,
            reobserved_seq,
            TS,
            key_id,
        ),
    )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def seed_exclusion_sha(
    conn: sqlite3.Connection,
    *,
    sha256: str,
    reason: str = "motivo",
    note: str | None = None,
    use_previous: bool = False,
) -> str:
    """Exclusão por conteúdo."""
    conn.execute(
        "INSERT INTO file_exclusion (sha256, reason, note, use_previous, created_at)"
        " VALUES (?, ?, ?, ?, ?)",
        (sha256, reason, note, int(use_previous), TS),
    )
    return sha256


def seed_exclusion_path(
    conn: sqlite3.Connection,
    *,
    original_path: str,
    sha256: str,
    reason: str = "motivo",
    note: str | None = None,
) -> tuple[str, str]:
    """Exclusão do par (caminho, conteúdo)."""
    conn.execute(
        "INSERT INTO file_exclusion_path (original_path, sha256, reason, note,"
        " created_at) VALUES (?, ?, ?, ?, ?)",
        (original_path, sha256, reason, note, TS),
    )
    return original_path, sha256


def seed_exception(
    conn: sqlite3.Connection,
    *,
    path: str,
    source_id: str = "fonte",
    motivo: str = "motivo",
    criado_por: str | None = None,
    expira_em: str | None = None,
) -> str:
    """Exceção do lago por caminho."""
    conn.execute(
        "INSERT INTO lake_exception (path, source_id, motivo, criado_por, criado_em,"
        " expira_em) VALUES (?, ?, ?, ?, ?, ?)",
        (path, source_id, motivo, criado_por, TS, expira_em),
    )
    return path


def seed_lease(
    conn: sqlite3.Connection,
    *,
    name: str = "lease:teste",
    holder: str = "dono",
    key_id: str,
    acquired_at: str = TS,
    expires_at: str | None = None,
    details: dict | None = None,
) -> str:
    """Concessão; ``expires_at`` padrão é uma hora depois de ``acquired_at``."""
    if expires_at is None:
        expires_at = clock.to_db(clock.from_db(acquired_at) + timedelta(hours=1))
    conn.execute(
        "INSERT INTO lease (name, holder, key_id, acquired_at, renewed_at,"
        " expires_at, details) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            name,
            holder,
            key_id,
            acquired_at,
            acquired_at,
            expires_at,
            None if details is None else json.dumps(details),
        ),
    )
    return name


def build_fixture(dest: Path) -> Path:
    """Gera um ledger populado com uma linha de cada tabela de dados.

    ``tests/fixtures/ledger_v<N>.db`` é o resultado desta função rodada **com o
    esquema da versão N**. Ao criar a versão N+1, o arquivo da versão N continua
    congelado no repositório: não o regenere com o código novo.
    """
    dest.unlink(missing_ok=True)
    db.open_ledger(str(dest))
    conn = db.connect(str(dest))
    try:
        with db.write(conn):
            key = seed_key(conn, collect=("fonte",), convert=("lago",), policy=True)
            run = seed_run(conn, key_id=key, status="success")
            sha = seed_artifact(conn, gdrive_path="fonte/arquivo.csv", ext="csv")
            seed_version(
                conn,
                sha256=sha,
                run_id=run,
                verified=True,
                gdrive_path="fonte/arquivo.csv",
                key_id=key,
                manifest={"k": "v"},
            )
            seed_exclusion_sha(conn, sha256=sha_of("excluido"))
            seed_exclusion_path(conn, original_path="fonte/arquivo.csv", sha256=sha)
            seed_exception(conn, path="fonte/excecao.csv")
            seed_lease(conn, key_id=key)
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    return dest


if __name__ == "__main__":
    target = Path(__file__).resolve().parent.parent / "fixtures" / "ledger_v1.db"
    print(build_fixture(target))
