"""Concorrência do lote: dois processos, processo morto e trava esgotada."""

from __future__ import annotations

import multiprocessing
import sqlite3
from collections.abc import Iterator

import pytest
from support.api import Api
from support.batch_workers import (
    die_inside_transaction,
    make_items,
    post_batch,
    same_batch,
    write_lots,
)

from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys

LOTS = 20
SIZE = 50
ROUNDS = 10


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


def _scalar(db_path: str, sql: str) -> int:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(sql).fetchone()[0]
    finally:
        conn.close()


def _assert_intact(db_path: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        conn.close()


def test_two_processes_write_batches_concurrently(db_path: str) -> None:
    keys = HostKeys(db_path)
    key_1 = keys.create("host-1", collect=("fonte-1",))
    key_2 = keys.create("host-2", collect=("fonte-2",))
    ctx = multiprocessing.get_context("spawn")
    out = ctx.Queue()
    procs = [
        ctx.Process(target=write_lots, args=(db_path, key, source, LOTS, SIZE, out))
        for key, source in ((key_1, "fonte-1"), (key_2, "fonte-2"))
    ]
    for proc in procs:
        proc.start()
    results = [out.get(timeout=180) for _ in procs]
    for proc in procs:
        proc.join(timeout=60)
        assert proc.exitcode == 0
    for result in results:
        assert [status for status, _ in result] == [200] * LOTS
        assert all(inserted == SIZE for _, inserted in result)
    total = 2 * LOTS * SIZE
    assert _scalar(db_path, "SELECT count(*) FROM file_version") == total
    assert _scalar(db_path, "SELECT count(*) FROM artifact") == total
    assert _scalar(db_path, "SELECT sum(ref_count) FROM artifact") == total
    # id sem lacuna: todo número de 1 ao total foi usado
    assert _scalar(db_path, "SELECT max(id) FROM file_version") == total
    for source in ("fonte-1", "fonte-2"):
        ids = _scalar(
            db_path,
            f"SELECT count(DISTINCT id) FROM file_version WHERE source_id = '{source}'",
        )
        assert ids == LOTS * SIZE
    _assert_intact(db_path)


def test_two_processes_send_the_same_batch(db_path: str) -> None:
    key_1 = HostKeys(db_path).create("host-1", collect=("fonte-a",))
    key_2 = HostKeys(db_path).create("host-2", collect=("fonte-a",))
    items = make_items("fonte-a", "base", 8)
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    out = ctx.Queue()
    procs = [
        ctx.Process(target=same_batch, args=(db_path, key, items, barrier, ROUNDS, out))
        for key in (key_1, key_2)
    ]
    for proc in procs:
        proc.start()
    results = [out.get(timeout=180) for _ in procs]
    for proc in procs:
        proc.join(timeout=60)
        assert proc.exitcode == 0
    for number in range(ROUNDS):
        (s1, replay_1, ids_1), (s2, replay_2, ids_2) = (r[number] for r in results)
        assert (s1, s2) == (200, 200)
        assert ids_1 == ids_2 and None not in ids_1
        # um dos dois gravou; o outro recebeu a reentrega de tudo
        assert sorted([all(replay_1), all(replay_2)]) == [False, True]
        assert not any(replay_1) or all(replay_1)
        assert not any(replay_2) or all(replay_2)
    assert _scalar(db_path, "SELECT count(*) FROM file_version") == 8 * ROUNDS
    assert _scalar(db_path, "SELECT count(DISTINCT event_id) FROM file_version") == (
        8 * ROUNDS
    )
    assert _scalar(db_path, "SELECT sum(ref_count) FROM artifact") == 8 * ROUNDS
    _assert_intact(db_path)


def test_process_killed_mid_transaction_leaves_ledger_consistent(
    db_path: str, key_a: str
) -> None:
    ctx = multiprocessing.get_context("spawn")
    proc = ctx.Process(target=die_inside_transaction, args=(db_path,))
    proc.start()
    proc.join(timeout=60)
    assert proc.exitcode == 7
    assert _scalar(db_path, "SELECT count(*) FROM artifact") == 0
    _assert_intact(db_path)
    status, body = post_batch(
        LedgerServer(db_path), key_a, make_items("fonte-a", "depois", 5)
    )
    assert status == 200 and body["counts"]["inserted"] == 5
    assert _scalar(db_path, "SELECT count(*) FROM file_version") == 5
    _assert_intact(db_path)


def _short_server(db_path: str) -> LedgerServer:
    return LedgerServer(db_path, busy_timeout_ms=200)


def test_lock_exhausted_on_batch_returns_503_and_writes_nothing(
    db_path: str, key_a: str, holder: sqlite3.Connection
) -> None:
    api = Api(_short_server(db_path), key_a)
    resp = api.post("/batch", {"items": make_items("fonte-a", "x", 3)})
    assert resp.status == 503
    assert resp.headers["Retry-After"] == "2"
    assert resp.problem_type == "service-unavailable"
    assert resp.json["title"] == "Banco ocupado"
    holder.execute("ROLLBACK")
    assert _scalar(db_path, "SELECT count(*) FROM file_version") == 0
    assert _scalar(db_path, "SELECT count(*) FROM artifact") == 0
    assert _scalar(db_path, "SELECT count(*) FROM fetch_run") == 0


def test_retry_after_the_lock_is_released_succeeds(
    db_path: str, key_a: str, holder: sqlite3.Connection
) -> None:
    api = Api(_short_server(db_path), key_a)
    body = {"items": make_items("fonte-a", "x", 3)}
    assert api.post("/batch", body).status == 503
    holder.execute("ROLLBACK")
    resp = api.post("/batch", body)
    assert resp.status == 200 and resp.json["counts"]["inserted"] == 3
