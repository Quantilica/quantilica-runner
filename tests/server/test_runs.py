"""Execuções: abrir, fechar e ler."""

from __future__ import annotations

import sqlite3
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta

from quantilica.core.ledger_contract import RunGetResponse, RunResponse
from support import factories
from support.api import Api

from quantilica.runner.ledger import db
from quantilica.runner.ledger.clock import ManualClock, to_db
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def _uid() -> str:
    return str(uuid.uuid4())


def _open(api: Api, uid: str | None = None, **extra: object):
    body = {"run_uid": uid or _uid(), "fetcher": "f", "command": "c", **extra}
    return api.post("/runs", body)


def _row(db_path: str, uid: str) -> sqlite3.Row:
    conn = db.connect(db_path)
    try:
        conn.row_factory = sqlite3.Row
        return conn.execute(
            "SELECT * FROM fetch_run WHERE run_uid = ?", (uid,)
        ).fetchone()
    finally:
        conn.close()


def test_open_creates_with_201(api: Api, db_path: str) -> None:
    uid = _uid()
    resp = _open(api, uid, slug="s", hostname="h", git_sha="abc", details={"x": 1})
    assert resp.status == 201
    RunResponse.model_validate(resp.json)
    data = resp.json["data"]
    assert resp.json["created"] is True
    assert data["run_uid"] == uid
    assert data["status"] == "running"
    assert data["details"] == {"x": 1}
    assert data["finished_at"] is None
    assert data["started_at"] == data["received_at"] == "2026-01-01T00:00:00Z"
    assert _row(db_path, uid)["key_id"] is not None


def test_open_is_idempotent_and_does_not_alter(api: Api, clock: ManualClock) -> None:
    uid = _uid()
    first = _open(api, uid)
    clock.advance(minutes=5)
    second = api.post("/runs", {"run_uid": uid, "fetcher": "outro", "command": "outro"})
    assert second.status == 200
    assert second.json["created"] is False
    assert second.json["data"] == first.json["data"]


def test_open_uses_started_at_from_the_body(api: Api) -> None:
    resp = _open(api, started_at="2025-12-31T10:00:00.500000-03:00")
    assert resp.json["data"]["started_at"] == "2025-12-31T13:00:00.500000Z"


def test_wire_dates_drop_a_zero_fraction_like_the_portal(
    api: Api, clock: ManualClock
) -> None:
    clock.advance(microseconds=250)
    data = _open(api).json["data"]
    assert data["received_at"] == "2026-01-01T00:00:00.000250Z"


def test_provisional_run_from_a_batch_is_filled_on_open(
    api: Api, db_path: str, clock: ManualClock, key_a: str
) -> None:
    uid = _uid()
    conn = db.connect(db_path)
    key_id = key_a.split(".")[1]
    factories.seed_run(
        conn,
        run_uid=uid,
        fetcher="auto",
        command="auto",
        started_at=to_db(T0 + timedelta(hours=2)),
        key_id=key_id,
        details={"auto": True},
    )
    conn.close()
    resp = _open(api, uid, details={"real": True}, started_at="2026-01-01T00:00:00Z")
    assert resp.status == 200
    assert resp.json["created"] is False
    data = resp.json["data"]
    assert data["fetcher"] == "f"
    assert data["command"] == "c"
    assert data["details"] == {"real": True}
    # a menor das duas datas de início
    assert data["started_at"] == "2026-01-01T00:00:00Z"


def test_provisional_run_without_owner_is_adopted(
    api: Api, db_path: str, key_a: str
) -> None:
    uid = _uid()
    conn = db.connect(db_path)
    factories.seed_run(conn, run_uid=uid, details={"auto": True})
    conn.close()
    assert _open(api, uid).status == 200
    assert _row(db_path, uid)["key_id"] == key_a.split(".")[1]


def test_provisional_run_of_another_key_is_409(
    server: LedgerServer, db_path: str, key_a: str, key_b: str
) -> None:
    uid = _uid()
    conn = db.connect(db_path)
    factories.seed_run(
        conn, run_uid=uid, key_id=key_b.split(".")[1], details={"auto": True}
    )
    conn.close()
    resp = _open(Api(server, key_a), uid)
    assert resp.status == 409
    assert resp.problem_type == "conflict"


def test_clock_is_read_inside_the_write_transaction(db_path: str, key_a: str) -> None:
    """Quando o servidor lê o relógio, ele já tem a trava de escrita."""
    probe = sqlite3.connect(db_path, timeout=0, isolation_level=None)
    held: list[bool] = []

    class SpyClock:
        def now(self) -> datetime:
            try:
                probe.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError:
                held.append(True)
            else:
                probe.execute("ROLLBACK")
                held.append(False)
            return T0

    api = Api(LedgerServer(db_path, clock=SpyClock()), key_a)
    assert _open(api).status == 201
    probe.close()
    assert held and all(held)


def test_waiting_for_the_lock_does_not_shorten_the_recorded_time(
    db_path: str, key_a: str
) -> None:
    clock = ManualClock(T0)
    api = Api(LedgerServer(db_path, clock=clock), key_a)
    locked = threading.Event()

    def hold_then_release() -> None:
        holder = sqlite3.connect(db_path, isolation_level=None)
        holder.execute("BEGIN IMMEDIATE")
        locked.set()
        time.sleep(0.3)
        clock.advance(seconds=10)  # o relógio anda enquanto o servidor espera
        holder.execute("COMMIT")
        holder.close()

    thread = threading.Thread(target=hold_then_release)
    thread.start()
    locked.wait(5)
    resp = _open(api)
    thread.join()
    assert resp.status == 201
    assert resp.json["data"]["received_at"] == "2026-01-01T00:00:10Z"


# --- fechar -------------------------------------------------------------------


def test_close_computes_duration_and_merges_details(
    api: Api, clock: ManualClock
) -> None:
    uid = _uid()
    _open(api, uid, details={"a": 1, "b": 2})
    clock.advance(seconds=90, microseconds=900_000)
    resp = api.patch(
        f"/runs/{uid}",
        {"status": "success", "exit_code": 0, "details": {"b": 3, "c": 4}},
    )
    assert resp.status == 200
    RunGetResponse.model_validate(resp.json)
    data = resp.json["data"]
    assert data["status"] == "success"
    assert data["duration_s"] == 90
    assert data["exit_code"] == 0
    assert data["details"] == {"a": 1, "b": 3, "c": 4}
    assert data["finished_at"] == "2026-01-01T00:01:30.900000Z"


def test_close_with_explicit_values(api: Api) -> None:
    uid = _uid()
    _open(api, uid)
    resp = api.patch(
        f"/runs/{uid}",
        {
            "status": "failed",
            "finished_at": "2026-01-01T00:10:00Z",
            "duration_s": 7,
            "exit_code": 2,
        },
    )
    data = resp.json["data"]
    assert (data["status"], data["duration_s"], data["exit_code"]) == ("failed", 7, 2)
    assert data["finished_at"] == "2026-01-01T00:10:00Z"


def test_close_twice_is_safe_and_keeps_exit_code(api: Api) -> None:
    uid = _uid()
    _open(api, uid)
    api.patch(f"/runs/{uid}", {"status": "failed", "exit_code": 3})
    again = api.patch(f"/runs/{uid}", {"status": "success"})
    assert again.status == 200
    assert again.json["data"]["status"] == "success"
    assert again.json["data"]["exit_code"] == 3


def test_close_negative_duration_is_clamped_to_zero(api: Api) -> None:
    uid = _uid()
    _open(api, uid, started_at="2026-01-02T00:00:00Z")
    resp = api.patch(f"/runs/{uid}", {"status": "success"})
    assert resp.json["data"]["duration_s"] == 0


def test_close_unknown_run_is_404(api: Api) -> None:
    uid = _uid()
    resp = api.patch(f"/runs/{uid}", {"status": "success"})
    assert resp.status == 404
    assert resp.problem_type == "not-found"
    assert resp.json["detail"] == f"Execução {uid} não existe."


def test_close_invalid_status_is_422(api: Api) -> None:
    uid = _uid()
    _open(api, uid)
    resp = api.patch(f"/runs/{uid}", {"status": "running"})
    assert resp.status == 422
    assert resp.json["errors"][0]["field"] == "status"


def test_close_by_another_key_is_409_and_audited(
    server: LedgerServer, api: Api, key_b: str, db_path: str
) -> None:
    uid = _uid()
    _open(api, uid)
    other = Api(server, key_b)
    resp = other.patch(
        f"/runs/{uid}", {"status": "success"}, headers={"X-Actor": "alguém"}
    )
    assert resp.status == 409
    assert resp.problem_type == "conflict"
    assert _row(db_path, uid)["status"] == "running"
    conn = db.connect(db_path)
    rows = conn.execute(
        "SELECT key_id, actor, declared, action, target_type, target_id FROM audit"
    ).fetchall()
    conn.close()
    assert rows == [
        (key_b.split(".")[1], "host-b", "alguém", "run.close.denied", "run", uid)
    ]


def test_close_of_a_run_without_owner_adopts_the_key(
    api: Api, db_path: str, key_a: str
) -> None:
    uid = _uid()
    conn = db.connect(db_path)
    factories.seed_run(conn, run_uid=uid, key_id=None)
    conn.close()
    assert api.patch(f"/runs/{uid}", {"status": "success"}).status == 200
    assert _row(db_path, uid)["key_id"] == key_a.split(".")[1]


# --- ler ----------------------------------------------------------------------


def test_get_run(api: Api) -> None:
    uid = _uid()
    created = _open(api, uid).json["data"]
    resp = api.get(f"/runs/{uid}")
    assert resp.status == 200
    RunGetResponse.model_validate(resp.json)
    assert resp.json == {"data": created}
    assert "key_id" not in resp.json["data"]


def test_get_unknown_run_is_404(api: Api) -> None:
    uid = _uid()
    resp = api.get(f"/runs/{uid}")
    assert resp.status == 404
    assert resp.json["detail"] == f"Execução {uid} não existe."


def test_every_refusal_is_problem_json(api: Api) -> None:
    for resp in (
        api.get(f"/runs/{_uid()}"),
        api.post("/runs", raw=b"x"),
        api.get("/runs/zzz"),
        api.get("/runs/zzz", key=None),
    ):
        assert resp.problem_type
        assert resp.json["status"] == resp.status


def test_key_must_exist_for_the_run_key_id(db_path: str, clock: ManualClock) -> None:
    """A chave de outro banco não abre execução (id desconhecido, 403)."""
    other = HostKeys(db_path, clock=clock).create("x")
    HostKeys(db_path, clock=clock).revoke(other.split(".")[1])
    api = Api(LedgerServer(db_path, clock=clock), other)
    assert _open(api).status == 403
