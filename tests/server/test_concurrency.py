"""Concorrência: trava esgotada, erros do SQLite e dois processos."""

from __future__ import annotations

import json
import multiprocessing
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
from support.api import Api
from support.server_workers import contend

from quantilica.runner.ledger import dispatch
from quantilica.runner.ledger.auth import Caller
from quantilica.runner.ledger.clock import to_db
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.entry import Request, Response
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
    assert resp.json["title"] == "Banco ocupado"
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
    def broken(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
        conn.execute("INSERT INTO fetch_run (run_uid) VALUES ('curto')")
        return Response()

    api = Api(
        LedgerServer(
            db_path, extra_routes=[dispatch.ExtraRoute("GET", "/quebra", broken)]
        ),
        key_a,
    )
    resp = api.get("/quebra")
    assert resp.status == 500
    assert resp.problem_type == "internal-error"
    assert resp.json["title"] == "Erro interno do servidor"
    assert resp.json["detail"] == (
        "Ocorreu um erro inesperado. Tente novamente mais tarde."
    )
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


# --- chave reconferida depois da espera pela trava ---------------------------------


def _revoke_like_host_keys(conn: sqlite3.Connection) -> None:
    conn.execute("UPDATE host_key_source SET active = 0")
    conn.execute(
        "UPDATE host_key SET revoked_at = ?", (to_db(datetime(2026, 1, 1, tzinfo=UTC)),)
    )


def _drop_sources(conn: sqlite3.Connection) -> None:
    conn.execute("UPDATE host_key_source SET active = 0 WHERE role = 'collect'")


def _wait_for_the_lock(
    server: LedgerServer,
    call: tuple[str, str, str, dict[str, Any]],
    holder: sqlite3.Connection,
    change,
) -> tuple[int, dict[str, Any]]:
    """Pedido preso na trava; a chave muda e a trava é solta; devolve a resposta."""
    result: list[tuple[int, dict[str, Any]]] = []
    method, path, key, body = call
    headers = {"Authorization": f"Bearer {key}"}

    def run() -> None:
        status, _, raw = server.handle(method, path, headers, json.dumps(body).encode())
        result.append((status, json.loads(raw)))

    thread = threading.Thread(target=run)
    thread.start()
    time.sleep(0.4)
    assert not result, "o pedido devia estar esperando a trava"
    change(holder)
    holder.execute("COMMIT")
    thread.join(10)
    return result[0]


_ROUTES = {
    "acquire": ("POST", "/leases", {"name": "ingest:stream:fonte-a", "holder": "h"}),
    "renew": ("PUT", "/leases/ingest:stream:fonte-a", {"holder": "h"}),
    "release": ("DELETE", "/leases/ingest:stream:fonte-a?holder=h", {}),
    "open_run": ("POST", "/runs", {"fetcher": "f", "command": "c"}),
}


@pytest.mark.parametrize("route", sorted(_ROUTES))
@pytest.mark.parametrize("change", [_revoke_like_host_keys, _drop_sources])
def test_write_waiting_for_the_lock_rechecks_the_key(
    db_path: str,
    key_a: str,
    holder: sqlite3.Connection,
    route: str,
    change,  # noqa: ANN001
) -> None:
    if route == "open_run" and change is _drop_sources:
        pytest.skip("abrir execução não depende das listas")
    method, path, body = _ROUTES[route]
    body = dict(body)
    if route == "open_run":
        body["run_uid"] = str(uuid.uuid4())
    call = (method, "/api/v2/admin/ingest" + path, key_a, body)
    server = LedgerServer(db_path)
    holder.execute("ROLLBACK")
    holder.execute("BEGIN IMMEDIATE")
    status, problem = _wait_for_the_lock(server, call, holder, change)
    assert status == 403
    assert problem["type"].endswith("forbidden")
    assert _count(db_path, "lease") == 0
    assert _count(db_path, "fetch_run") == 0


def test_close_run_waiting_for_the_lock_rechecks_the_key(
    db_path: str, key_a: str, holder: sqlite3.Connection
) -> None:
    server = LedgerServer(db_path)
    holder.execute("ROLLBACK")
    uid = str(uuid.uuid4())
    api = Api(server, key_a)
    assert (
        api.post("/runs", {"run_uid": uid, "fetcher": "f", "command": "c"}).status
        == 201
    )
    holder.execute("BEGIN IMMEDIATE")
    call = (
        "PATCH",
        f"/api/v2/admin/ingest/runs/{uid}",
        key_a,
        {"status": "success"},
    )
    status, _ = _wait_for_the_lock(server, call, holder, _revoke_like_host_keys)
    assert status == 403
    check = sqlite3.connect(db_path)
    try:
        assert check.execute("SELECT status FROM fetch_run").fetchone()[0] == "running"
    finally:
        check.close()
