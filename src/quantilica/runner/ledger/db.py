"""Conexão SQLite do ledger, transações, tradução de erros e migração.

Uma conexão por chamada: quem chama abre, usa e fecha. A ordem dos pragmas é fixa
e começa pela espera (``busy_timeout``). Escritas usam ``write()``
(``BEGIN IMMEDIATE``); leituras com várias consultas usam ``read()`` (``BEGIN``
adiado, só para ter um instantâneo consistente).
"""

from __future__ import annotations

import logging
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager

from . import schema
from .errors import (
    LedgerProblem,
    NotALedger,
    SchemaTooNew,
    internal_error,
    service_unavailable,
)

log = logging.getLogger(__name__)

#: Versão mínima do SQLite (``UPDATE ... FROM``, ``RETURNING``, ``->>``).
MIN_SQLITE_VERSION = (3, 38, 0)
DEFAULT_BUSY_TIMEOUT_MS = 5000
JOURNAL_SIZE_LIMIT = 268_435_456

# Códigos primários do SQLite (``sqlite_errorcode & 0xFF``).
_BUSY = {5, 6}
_ENVIRONMENT = {
    13: "Disco cheio; nada foi gravado.",
    10: "Erro de entrada e saída no arquivo do banco; nada foi gravado.",
    8: "Arquivo do banco somente leitura; nada foi gravado.",
    14: "Não foi possível abrir o arquivo do banco; nada foi gravado.",
    11: "Arquivo do banco ilegível (corrompido); nada foi gravado.",
    26: "O arquivo do banco não é um banco SQLite legível; nada foi gravado.",
}


def translate_error(exc: BaseException) -> LedgerProblem:
    """Converte uma exceção em ``LedgerProblem``.

    Trava ocupada e falhas de ambiente viram 503 (nada nesses erros é culpa do
    evento, então a fila do cliente deve guardá-lo). O resto é 500, sem o texto da
    exceção no corpo; o traceback vai para o log.
    """
    if isinstance(exc, LedgerProblem):
        return exc
    code = getattr(exc, "sqlite_errorcode", None)
    if isinstance(exc, sqlite3.Error) and code is not None:
        primary = code & 0xFF
        if primary in _BUSY:
            return service_unavailable(
                "Banco ocupado; nada foi gravado. Repita a chamada.",
                retry_after=2,
                title="Banco ocupado",
            )
        if primary in _ENVIRONMENT:
            return service_unavailable(_ENVIRONMENT[primary], retry_after=30)
    log.error("erro inesperado no servidor do ledger", exc_info=exc)
    return internal_error()


def _is_unavailable(exc: BaseException) -> bool:
    return translate_error(exc).status == 503


def _check_sqlite_version() -> None:
    if sqlite3.sqlite_version_info < MIN_SQLITE_VERSION:
        needed = ".".join(map(str, MIN_SQLITE_VERSION))
        raise RuntimeError(
            f"SQLite {sqlite3.sqlite_version} é antigo demais: o ledger exige "
            f"{needed} ou mais novo. Use um Python com SQLite mais recente."
        )


def _pragma_int(conn: sqlite3.Connection, name: str) -> int:
    row = conn.execute(f"PRAGMA {name}").fetchone()
    return int(row[0])


def _raw_connect(path: str, busy_timeout_ms: int) -> sqlite3.Connection:
    _check_sqlite_version()
    conn = sqlite3.connect(path, timeout=busy_timeout_ms / 1000, isolation_level=None)
    try:
        # busy_timeout antes de qualquer outro comando.
        conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute(f"PRAGMA journal_size_limit={JOURNAL_SIZE_LIMIT}")
    except BaseException:
        conn.close()
        raise
    return conn


def set_busy_timeout(conn: sqlite3.Connection, ms: int) -> None:
    """Ajusta a espera de uma conexão aberta (ex.: gravação de cache em 200 ms)."""
    conn.execute(f"PRAGMA busy_timeout={int(ms)}")


def _guard_version(conn: sqlite3.Connection) -> None:
    """Confere ``application_id`` e ``user_version``; roda em toda conexão."""
    app_id = _pragma_int(conn, "application_id")
    version = _pragma_int(conn, "user_version")
    if app_id not in (0, schema.APPLICATION_ID):
        raise NotALedger(f"application_id {app_id:#x} não é de um ledger")
    if version > schema.SCHEMA_VERSION:
        raise SchemaTooNew(version, schema.SCHEMA_VERSION)
    if version < schema.SCHEMA_VERSION:
        raise service_unavailable(
            "O ledger ainda não foi criado ou migrado; abra-o com open_ledger.",
            retry_after=30,
        )


def connect(
    path: str, *, busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS
) -> sqlite3.Connection:
    """Abre uma conexão para uso corrente (arquivo já criado por ``open_ledger``)."""
    try:
        conn = _raw_connect(path, busy_timeout_ms)
    except sqlite3.Error as exc:
        raise translate_error(exc) from exc
    try:
        _guard_version(conn)
    except BaseException as exc:
        conn.close()
        if isinstance(exc, sqlite3.Error):
            raise translate_error(exc) from exc
        raise
    return conn


@contextmanager
def write(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Transação de escrita: ``BEGIN IMMEDIATE``, ``COMMIT`` ou ``ROLLBACK``.

    Recusa se a conexão já está numa transação (``read()`` e ``write()`` não se
    aninham). Falhas de trava e de ambiente viram 503; as demais exceções do
    SQLite passam como estão, para a rota decidir.
    """
    if conn.in_transaction:
        raise RuntimeError("write() dentro de outra transação: feche read() antes")
    try:
        conn.execute("BEGIN IMMEDIATE")
    except sqlite3.Error as exc:
        if _is_unavailable(exc):
            raise translate_error(exc) from exc
        raise
    try:
        yield conn
        conn.execute("COMMIT")
    except BaseException as exc:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        if isinstance(exc, sqlite3.Error) and _is_unavailable(exc):
            raise translate_error(exc) from exc
        raise


@contextmanager
def read(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Instantâneo de leitura: ``BEGIN`` adiado e fechado ao sair."""
    if conn.in_transaction:
        raise RuntimeError("read() dentro de outra transação")
    conn.execute("BEGIN")
    try:
        yield conn
    except sqlite3.Error as exc:
        if _is_unavailable(exc):
            raise translate_error(exc) from exc
        raise
    finally:
        if conn.in_transaction:
            conn.execute("ROLLBACK")


def _has_tables(conn: sqlite3.Connection) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is not None


def _has_versions(conn: sqlite3.Connection) -> bool:
    try:
        return conn.execute("SELECT 1 FROM file_version LIMIT 1").fetchone() is not None
    except sqlite3.OperationalError:
        return False


def _set_wal(conn: sqlite3.Connection, attempts: int = 50) -> None:
    """``journal_mode=WAL`` com repetição: a troca pode disputar o arquivo novo."""
    for attempt in range(attempts):
        try:
            mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        except sqlite3.OperationalError as exc:
            primary = (exc.sqlite_errorcode or 0) & 0xFF
            if attempt == attempts - 1 or primary not in _BUSY:
                raise
            time.sleep(0.02)
            continue
        if str(mode).lower() != "wal":
            raise RuntimeError(f"não foi possível ativar o modo WAL (modo: {mode})")
        return


def open_ledger(
    path: str,
    *,
    busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
    before_migration: Callable[[str, int], None] | None = None,
) -> None:
    """Cria o arquivo se faltar e leva o esquema à versão atual.

    Seguro com vários processos abrindo juntos: a migração roda em
    ``BEGIN IMMEDIATE`` e relê ``user_version`` depois de obter a trava. Só migra
    para frente (versão maior que a do programa levanta ``SchemaTooNew``).
    ``before_migration(path, versão_do_arquivo)`` é chamado antes de migrar um
    arquivo que já tem versões gravadas (é o gancho da cópia de segurança).
    """
    try:
        conn = _raw_connect(path, busy_timeout_ms)
    except sqlite3.Error as exc:
        raise translate_error(exc) from exc
    try:
        app_id = _pragma_int(conn, "application_id")
        if app_id not in (0, schema.APPLICATION_ID):
            raise NotALedger(f"application_id {app_id:#x} não é de um ledger")
        _set_wal(conn)
        try:
            _migrate(conn, path, before_migration)
        except sqlite3.Error as exc:
            if _is_unavailable(exc):
                raise translate_error(exc) from exc
            raise
    finally:
        conn.close()


def _migrate(
    conn: sqlite3.Connection,
    path: str,
    before_migration: Callable[[str, int], None] | None,
) -> None:
    version = _pragma_int(conn, "user_version")
    if version > schema.SCHEMA_VERSION:
        raise SchemaTooNew(version, schema.SCHEMA_VERSION)
    if version == schema.SCHEMA_VERSION:
        return
    if version >= 1 and before_migration is not None and _has_versions(conn):
        before_migration(path, version)
    conn.execute("BEGIN IMMEDIATE")
    try:
        # Outro processo pode ter migrado enquanto esperávamos a trava.
        version = _pragma_int(conn, "user_version")
        if version > schema.SCHEMA_VERSION:
            raise SchemaTooNew(version, schema.SCHEMA_VERSION)
        if version == 0:
            app_id = _pragma_int(conn, "application_id")
            if app_id == 0 and _has_tables(conn):
                raise NotALedger("o arquivo tem tabelas, mas não é um ledger")
            conn.execute(f"PRAGMA application_id={schema.APPLICATION_ID}")
        for number in range(version, schema.SCHEMA_VERSION):
            for statement in schema.MIGRATIONS[number]:
                conn.execute(statement)
            conn.execute(f"PRAGMA user_version={number + 1}")
        conn.execute("COMMIT")
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
