"""Armazenamento: conexão, pragmas, transações, erros, esquema e migração."""

from __future__ import annotations

import multiprocessing
import shutil
import sqlite3
import statistics
import time
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from support import factories
from support.workers import open_together

from quantilica.runner.ledger import clock, db, schema
from quantilica.runner.ledger.errors import (
    LedgerProblem,
    NotALedger,
    SchemaTooNew,
)

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"


class RecordingConnection(sqlite3.Connection):
    """Conexão que registra os comandos executados, na ordem."""

    log: list[str] = []

    def execute(self, sql, *args):  # type: ignore[override]
        RecordingConnection.log.append(sql)
        return super().execute(sql, *args)


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    RecordingConnection.log = []
    real_connect = sqlite3.connect

    def connect(*args, **kwargs):
        return real_connect(*args, factory=RecordingConnection, **kwargs)

    monkeypatch.setattr(db.sqlite3, "connect", connect)
    return RecordingConnection.log


# --- pragmas e ordem de abertura -------------------------------------------------


def test_busy_timeout_is_applied_before_any_other_command(
    db_path: str, recorded: list[str]
) -> None:
    db.connect(db_path).close()
    assert recorded[0].startswith("PRAGMA busy_timeout=")
    assert recorded[1:4] == [
        "PRAGMA foreign_keys=ON",
        "PRAGMA synchronous=NORMAL",
        f"PRAGMA journal_size_limit={db.JOURNAL_SIZE_LIMIT}",
    ]


def test_every_connection_has_wal_and_pragmas(db_path: str) -> None:
    for _ in range(2):
        conn = db.connect(db_path)
        try:
            assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
            assert conn.execute("PRAGMA synchronous").fetchone()[0] == 1  # NORMAL
            assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
            assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
            limit = conn.execute("PRAGMA journal_size_limit").fetchone()[0]
            assert limit == db.JOURNAL_SIZE_LIMIT
        finally:
            conn.close()


def test_busy_timeout_is_configurable(db_path: str) -> None:
    conn = db.connect(db_path, busy_timeout_ms=200)
    try:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 200
        db.set_busy_timeout(conn, 50)
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 50
    finally:
        conn.close()


def test_foreign_keys_are_enforced(conn: sqlite3.Connection) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        with db.write(conn):
            conn.execute(
                "INSERT INTO lease (name, holder, key_id, acquired_at, renewed_at,"
                " expires_at) VALUES ('n', 'h', 'naoexiste', ?, ?, ?)",
                (factories.TS, factories.TS, factories.TS),
            )


def test_user_version_and_application_id(db_path: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        assert (
            conn.execute("PRAGMA user_version").fetchone()[0] == schema.SCHEMA_VERSION
        )
        assert conn.execute("PRAGMA application_id").fetchone()[0] == 0x51524C47
    finally:
        conn.close()


def test_meta_starts_with_reobserved_seq_zero(conn: sqlite3.Connection) -> None:
    row = conn.execute("SELECT value FROM meta WHERE key='reobserved_seq'").fetchone()
    assert row == ("0",)


# --- transações ------------------------------------------------------------------


def test_write_uses_begin_immediate(db_path: str, recorded: list[str]) -> None:
    conn = db.connect(db_path)
    try:
        with db.write(conn):
            conn.execute("SELECT 1")
    finally:
        conn.close()
    assert "BEGIN IMMEDIATE" in recorded
    assert recorded.index("BEGIN IMMEDIATE") < recorded.index("COMMIT")


def test_write_commits_and_rolls_back(conn: sqlite3.Connection) -> None:
    with db.write(conn):
        factories.seed_key(conn)
    with pytest.raises(ZeroDivisionError):
        with db.write(conn):
            factories.seed_key(conn, key_id="bbbb0002", name="outra")
            raise ZeroDivisionError
    assert not conn.in_transaction
    names = [r[0] for r in conn.execute("SELECT name FROM host_key")]
    assert names == ["host-teste"]


def test_read_must_be_closed_before_write(conn: sqlite3.Connection) -> None:
    with db.read(conn):
        conn.execute("SELECT count(*) FROM fetch_run").fetchone()
        with pytest.raises(RuntimeError, match="outra transação"):
            with db.write(conn):
                pass  # pragma: no cover
    assert not conn.in_transaction
    with db.write(conn):  # depois de fechado, escreve normalmente
        factories.seed_run(conn)


def test_write_does_not_nest_and_read_does_not_nest(conn: sqlite3.Connection) -> None:
    with db.write(conn):
        with pytest.raises(RuntimeError):
            with db.write(conn):
                pass  # pragma: no cover
        with pytest.raises(RuntimeError):
            with db.read(conn):
                pass  # pragma: no cover


def test_read_gives_a_consistent_snapshot(db_path: str) -> None:
    reader = db.connect(db_path)
    writer = db.connect(db_path)
    try:
        with db.read(reader):
            before = reader.execute("SELECT count(*) FROM fetch_run").fetchone()[0]
            with db.write(writer):  # leitor não bloqueia escritor em WAL
                factories.seed_run(writer)
            after = reader.execute("SELECT count(*) FROM fetch_run").fetchone()[0]
        assert before == after == 0
        assert reader.execute("SELECT count(*) FROM fetch_run").fetchone()[0] == 1
    finally:
        reader.close()
        writer.close()


# --- erros do SQLite --------------------------------------------------------------


def _error(code: int) -> sqlite3.Error:
    exc = sqlite3.OperationalError("x")
    exc.sqlite_errorcode = code  # type: ignore[attr-defined]
    return exc


@pytest.mark.parametrize("code", [5, 6, 5 | (2 << 8)])
def test_translate_busy_is_503_with_retry_after_2(code: int) -> None:
    problem = db.translate_error(_error(code))
    assert problem.status == 503
    assert problem.type == "service-unavailable"
    assert problem.headers == {"Retry-After": "2"}
    assert "nada foi gravado" in (problem.detail or "")


@pytest.mark.parametrize("code", [13, 10, 8, 14, 11, 26])
def test_translate_environment_errors_are_503_with_retry_after_30(code: int) -> None:
    problem = db.translate_error(_error(code))
    assert problem.status == 503
    assert problem.headers == {"Retry-After": "30"}


def test_translate_other_errors_is_500_without_exception_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    exc = sqlite3.IntegrityError("UNIQUE constraint failed: segredo.interno")
    exc.sqlite_errorcode = 19  # type: ignore[attr-defined]
    with caplog.at_level("ERROR"):
        problem = db.translate_error(exc)
    assert problem.status == 500
    assert problem.type == "internal-error"
    body = problem.body("/x")
    assert "segredo.interno" not in str(body)
    assert any("erro inesperado" in r.message for r in caplog.records)
    assert db.translate_error(ValueError("x")).status == 500


def test_problem_body_format() -> None:
    problem = LedgerProblem(
        409, type="conflict", title="Conflito", detail="d", lease={"a": 1}
    )
    assert problem.body("/api/x") == {
        "type": "https://docs.quantilica.com/problems/conflict",
        "title": "Conflito",
        "status": 409,
        "detail": "d",
        "instance": "/api/x",
        "lease": {"a": 1},
    }
    assert "instance" not in problem.body()
    assert LedgerProblem(404, type="not-found", title="T").body()["detail"] == "T"


def test_lock_held_elsewhere_becomes_503(db_path: str) -> None:
    holder = db.connect(db_path)
    waiter = db.connect(db_path, busy_timeout_ms=50)
    try:
        holder.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        with pytest.raises(LedgerProblem) as info:
            with db.write(waiter):
                pass  # pragma: no cover
        assert time.monotonic() - started < 2
        assert info.value.status == 503
        assert info.value.headers["Retry-After"] == "2"
        assert not waiter.in_transaction
        holder.execute("ROLLBACK")
        with db.write(waiter):  # passa depois de soltar a trava
            factories.seed_run(waiter)
    finally:
        holder.close()
        waiter.close()


# --- versão, arquivo alheio, SQLite antigo -----------------------------------------


def test_open_ledger_is_idempotent(db_path: str) -> None:
    conn = db.connect(db_path)
    with db.write(conn):
        factories.seed_key(conn)
    conn.close()
    db.open_ledger(db_path)
    db.open_ledger(db_path)
    conn = db.connect(db_path)
    try:
        assert conn.execute("SELECT count(*) FROM host_key").fetchone()[0] == 1
    finally:
        conn.close()


def test_file_newer_than_program_is_refused(db_path: str) -> None:
    raw = sqlite3.connect(db_path)
    raw.execute(f"PRAGMA user_version={schema.SCHEMA_VERSION + 1}")
    raw.close()
    with pytest.raises(SchemaTooNew) as info:
        db.open_ledger(db_path)
    assert info.value.status == 503
    assert "Atualize" in (info.value.detail or "")
    # a checagem roda em toda conexão, não só na abertura
    with pytest.raises(SchemaTooNew):
        db.connect(db_path)


def test_stale_process_refuses_after_another_migrated(db_path: str) -> None:
    conn = db.connect(db_path)
    try:
        other = sqlite3.connect(db_path)
        other.execute(f"PRAGMA user_version={schema.SCHEMA_VERSION + 1}")
        other.close()
        with pytest.raises(SchemaTooNew):
            db.connect(db_path).close()
    finally:
        conn.close()


def test_connect_to_unmigrated_file_is_503(tmp_path: Path) -> None:
    path = str(tmp_path / "novo.db")
    with pytest.raises(LedgerProblem) as info:
        db.connect(path)
    assert info.value.status == 503
    assert "open_ledger" in (info.value.detail or "")


def test_foreign_application_id_is_refused(tmp_path: Path) -> None:
    path = str(tmp_path / "outro.db")
    raw = sqlite3.connect(path)
    raw.execute("PRAGMA application_id=12345")
    raw.execute("CREATE TABLE t (x)")
    raw.commit()
    raw.close()
    with pytest.raises(NotALedger):
        db.open_ledger(path)


def test_foreign_database_with_tables_is_refused_and_untouched(
    tmp_path: Path,
) -> None:
    path = str(tmp_path / "alheio.db")
    raw = sqlite3.connect(path)
    raw.execute("CREATE TABLE t (x)")
    raw.commit()
    raw.close()
    with pytest.raises(NotALedger):
        db.open_ledger(path)
    raw = sqlite3.connect(path)
    try:
        tables = [r[0] for r in raw.execute("SELECT name FROM sqlite_master")]
        assert tables == ["t"]
        assert raw.execute("PRAGMA application_id").fetchone()[0] == 0
    finally:
        raw.close()


def test_old_sqlite_is_refused(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(db.sqlite3, "sqlite_version_info", (3, 37, 2))
    monkeypatch.setattr(db.sqlite3, "sqlite_version", "3.37.2")
    with pytest.raises(RuntimeError, match=r"3\.38\.0"):
        db.open_ledger(str(tmp_path / "x.db"))
    assert not (tmp_path / "x.db").exists()


def test_migration_runs_pending_steps_and_calls_hook(
    monkeypatch: pytest.MonkeyPatch, db_path: str
) -> None:
    conn = db.connect(db_path)
    with db.write(conn):
        factories.seed_version(conn)
    conn.close()
    step = ("CREATE TABLE extra (x INTEGER)",)
    monkeypatch.setattr(schema, "MIGRATIONS", (*schema.MIGRATIONS, step))
    monkeypatch.setattr(schema, "SCHEMA_VERSION", 2)
    seen: list[tuple[str, int]] = []
    db.open_ledger(db_path, before_migration=lambda p, v: seen.append((p, v)))
    assert seen == [(db_path, 1)]
    raw = sqlite3.connect(db_path)
    try:
        assert raw.execute("PRAGMA user_version").fetchone()[0] == 2
        assert raw.execute("SELECT count(*) FROM extra").fetchone()[0] == 0
    finally:
        raw.close()
    db.open_ledger(db_path, before_migration=lambda p, v: seen.append((p, v)))
    assert len(seen) == 1  # já migrado: nada a fazer


def test_failed_migration_rolls_back_everything(
    monkeypatch: pytest.MonkeyPatch, db_path: str
) -> None:
    broken = ("CREATE TABLE ok (x)", "CREATE TABLE ok (x)")
    monkeypatch.setattr(schema, "MIGRATIONS", (*schema.MIGRATIONS, broken))
    monkeypatch.setattr(schema, "SCHEMA_VERSION", 2)
    with pytest.raises(sqlite3.OperationalError):
        db.open_ledger(db_path)
    raw = sqlite3.connect(db_path)
    try:
        assert raw.execute("PRAGMA user_version").fetchone()[0] == 1
        names = [r[0] for r in raw.execute("SELECT name FROM sqlite_master")]
        assert "ok" not in names
    finally:
        raw.close()


def test_hook_not_called_for_empty_ledger(
    monkeypatch: pytest.MonkeyPatch, db_path: str
) -> None:
    monkeypatch.setattr(schema, "MIGRATIONS", (*schema.MIGRATIONS, ("SELECT 1",)))
    monkeypatch.setattr(schema, "SCHEMA_VERSION", 2)
    seen: list[int] = []
    db.open_ledger(db_path, before_migration=lambda p, v: seen.append(v))
    assert seen == []


@pytest.mark.parametrize("fixture", sorted(FIXTURES.glob("ledger_v*.db")), ids=str)
def test_every_fixture_version_migrates_to_latest(
    fixture: Path, tmp_path: Path
) -> None:
    copy = tmp_path / "ledger.db"
    shutil.copy(fixture, copy)
    db.open_ledger(str(copy))
    conn = db.connect(str(copy))
    try:
        assert (
            conn.execute("PRAGMA user_version").fetchone()[0] == schema.SCHEMA_VERSION
        )
        assert conn.execute("SELECT count(*) FROM file_version").fetchone()[0] >= 1
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        conn.close()


def test_fixture_v1_exists() -> None:
    assert (FIXTURES / "ledger_v1.db").is_file()


# --- dois processos abrindo o arquivo novo juntos ---------------------------------


def test_two_processes_open_a_new_file_together_20_times(tmp_path: Path) -> None:
    paths = [str(tmp_path / f"round{i}.db") for i in range(20)]
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    queue = ctx.Queue()
    procs = [
        ctx.Process(target=open_together, args=(paths, barrier, queue))
        for _ in range(2)
    ]
    for proc in procs:
        proc.start()
    errors = [e for _ in procs for e in queue.get(timeout=120)]
    for proc in procs:
        proc.join(timeout=60)
        assert proc.exitcode == 0
    assert errors == []
    for path in paths:
        raw = sqlite3.connect(path)
        try:
            assert raw.execute("PRAGMA user_version").fetchone()[0] == 1
            assert raw.execute("PRAGMA application_id").fetchone()[0] == 0x51524C47
            assert raw.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            assert raw.execute("SELECT count(*) FROM meta").fetchone()[0] == 1
        finally:
            raw.close()


# --- datas -----------------------------------------------------------------------


def test_date_format_is_fixed_width_utc() -> None:
    plain = datetime(2026, 3, 4, 5, 6, 7, tzinfo=UTC)
    assert clock.to_db(plain) == "2026-03-04T05:06:07.000000Z"
    local = datetime(2026, 3, 4, 2, 6, 7, 500, tzinfo=timezone(timedelta(hours=-3)))
    assert clock.to_db(local) == "2026-03-04T05:06:07.000500Z"
    assert len(clock.to_db(plain)) == clock.DB_DATETIME_LENGTH == 27


def test_naive_datetime_is_refused() -> None:
    with pytest.raises(ValueError, match="fuso"):
        clock.to_db(datetime(2026, 1, 1))


@pytest.mark.parametrize(
    "text", ["", "2026-01-01T00:00:00Z", "2026-01-01 00:00:00.000000Z"]
)
def test_from_db_refuses_other_formats(text: str) -> None:
    with pytest.raises(ValueError):
        clock.from_db(text)


def test_text_order_equals_time_order_with_and_without_fraction() -> None:
    base = datetime(2026, 5, 6, 7, 8, 9, tzinfo=UTC)
    moments = [
        base + timedelta(microseconds=us)
        for us in (0, 1, 999, 500_000, 999_999, 1_000_000, 1_500_000, 61_000_000)
    ]
    moments += [base - timedelta(days=d, microseconds=d) for d in (1, 400)]
    texts = [clock.to_db(m) for m in moments]
    assert sorted(texts) == [clock.to_db(m) for m in sorted(moments)]
    assert [clock.from_db(t) for t in texts] == moments


def test_check_constraint_refuses_short_dates(conn: sqlite3.Connection) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        with db.write(conn):
            conn.execute(
                "INSERT INTO fetch_run (run_uid, fetcher, command, started_at,"
                " received_at) VALUES (?, 'f', 'c', '2026-01-01T00:00:00Z', ?)",
                ("0" * 36, factories.TS),
            )


def test_system_and_manual_clocks() -> None:
    assert clock.SystemClock().now().tzinfo is not None
    manual = clock.ManualClock()
    first = manual.now()
    manual.advance(seconds=90)
    assert manual.now() - first == timedelta(seconds=90)
    assert clock.now_db(manual) == clock.to_db(manual.now())


# --- custo ------------------------------------------------------------------------


@pytest.mark.slow
def test_opening_a_connection_is_cheap(db_path: str) -> None:
    samples = []
    for _ in range(200):
        started = time.perf_counter()
        db.connect(db_path).close()
        samples.append(time.perf_counter() - started)
    # Medida de ordem de grandeza; o limite folgado evita falha
    # por máquina carregada.
    assert statistics.median(samples) < 0.01


def test_split_statements_handles_comments_and_rejects_truncation() -> None:
    script = "-- ola; mundo\nCREATE TABLE a (x); -- fim\nSELECT 1;\n"
    assert len(schema.split_statements(script)) == 2
    with pytest.raises(ValueError):
        schema.split_statements("CREATE TABLE a (x")
