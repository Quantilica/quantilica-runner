"""Concorrência: trava esgotada, erros do SQLite e dois processos."""

from __future__ import annotations

import multiprocessing
import sqlite3
import uuid
from collections.abc import Iterator

import pytest
from support.api import Api
from support.server_workers import contend

from quantilica.runner.ledger import dispatch
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys

ROUNDS = 15


@pytest.fixture
def holder(db_path: str) -> Iterator[sqlite3.Connection]:
    """Segunda conexão segurando a trava de escrita."""
    conn = sqlite3.connect(db_path, isolation_level=None)
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    finally:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        conn.close()


def _count(db_path: str, table: str) -> int:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    finally:
        conn.close()


def _short_server(db_path: str) -> LedgerServer:
    return LedgerServer(db_path, busy_timeout_ms=200)


def test_lock_exhausted_returns_503(
    db_path: str, key_a: str, holder: sqlite3.Connection
) -> None:
    api = Api(_short_server(db_path), key_a)
    resp = api.post(
        "/runs", {"run_uid": str(uuid.uuid4()), "fetcher": "f", "command": "c"}
    )
    assert resp.status == 503
    assert resp.problem_type == "service-unavailable"
    assert resp.headers["Retry-After"] == "2"
    assert "nada foi gravado" in resp.json["detail"]


def test_lock_exhausted_on_leases_returns_503(
    db_path: str, key_a: str, holder: sqlite3.Connection
) -> None:
    api = Api(_short_server(db_path), key_a)
    for resp in (
        api.post("/leases", {"name": "x", "holder": "h"}),
        api.put("/leases/x", {"holder": "h"}),
        api.delete("/leases/x?holder=h"),
    ):
        assert resp.status == 503
        assert resp.headers["Retry-After"] == "2"
    assert _count(db_path, "lease") == 0


def test_503_does_not_write_and_retry_succeeds(
    db_path: str, key_a: str, holder: sqlite3.Connection
) -> None:
    api = Api(_short_server(db_path), key_a)
    body = {"run_uid": str(uuid.uuid4()), "fetcher": "f", "command": "c"}
    assert api.post("/runs", body).status == 503
    holder.execute("ROLLBACK")
    assert _count(db_path, "fetch_run") == 0
    again = api.post("/runs", body)
    assert again.status == 201
    assert _count(db_path, "fetch_run") == 1


def test_reads_do_not_wait_for_the_writer(
    db_path: str, key_a: str, holder: sqlite3.Connection
) -> None:
    api = Api(_short_server(db_path), key_a)
    assert api.get("/leases").status == 200


@pytest.mark.parametrize(
    ("code", "retry_after", "text"),
    [(13, "30", "Disco cheio"), (10, "30", "entrada e saída"), (14, "30", "abrir")],
)
def test_environment_errors_map_to_503(
    db_path: str,
    key_a: str,
    monkeypatch: pytest.MonkeyPatch,
    code: int,
    retry_after: str,
    text: str,
) -> None:
    api = Api(LedgerServer(db_path), key_a)
    real = dispatch.db.connect

    def failing(*args: object, **kwargs: object) -> sqlite3.Connection:
        error = sqlite3.OperationalError("falha injetada")
        error.sqlite_errorcode = code
        raise error

    monkeypatch.setattr(dispatch.db, "connect", failing)
    resp = api.get("/leases")
    monkeypatch.setattr(dispatch.db, "connect", real)
    assert resp.status == 503
    assert resp.headers["Retry-After"] == retry_after
    assert text in resp.json["detail"]
    assert api.get("/leases").status == 200


def test_integrity_error_inside_a_route_is_500_without_the_text(
    db_path: str, key_a: str
) -> None:
    def broken(conn: sqlite3.Connection, caller, request):  # noqa: ANN001, ANN202
        conn.execute("INSERT INTO fetch_run (run_uid) VALUES ('curto')")

    api = Api(
        LedgerServer(
            db_path, extra_routes=[dispatch.ExtraRoute("GET", "/quebra", broken)]
        ),
        key_a,
    )
    resp = api.get("/quebra")
    assert resp.status == 500
    assert resp.problem_type == "internal-error"
    assert "fetch_run" not in resp.raw.decode()


def test_two_processes_open_runs_and_race_for_leases(db_path: str) -> None:
    keys = HostKeys(db_path)
    key_1 = keys.create("host-1")
    key_2 = keys.create("host-2")
    uids = [str(uuid.uuid4()) for _ in range(ROUNDS)]
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    out = ctx.Queue()
    procs = [
        ctx.Process(target=contend, args=(db_path, key, label, uids, barrier, out))
        for key, label in ((key_1, "um"), (key_2, "dois"))
    ]
    for proc in procs:
        proc.start()
    results = [out.get(timeout=120) for _ in procs]
    for proc in procs:
        proc.join(timeout=60)
        assert proc.exitcode == 0
    for number in range(ROUNDS):
        runs = sorted(r[number][0] for r in results)
        leases = sorted(r[number][1] for r in results)
        created = sorted(r[number][2] for r in results)
        assert runs == [200, 201], (number, runs)
        assert leases == [200, 409], (number, leases)
        assert created == ["False", "True"]
    assert _count(db_path, "fetch_run") == ROUNDS
    assert _count(db_path, "lease") == ROUNDS
    conn = sqlite3.connect(db_path)
    assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    conn.close()
