"""Funções de processo dos testes de lote concorrente."""

from __future__ import annotations

import json
import os
import sqlite3
import uuid
from datetime import UTC, datetime
from multiprocessing.queues import Queue
from multiprocessing.synchronize import Barrier

from quantilica.runner.ledger.dispatch import API_PREFIX, LedgerServer
from support.factories import sha_of

OBSERVED = datetime(2026, 6, 1, tzinfo=UTC).isoformat()


def make_items(source: str, label: str, count: int, tag: str = "") -> list[dict]:
    """Itens sintéticos e únicos, com ``event_id`` derivado do rótulo."""
    return [
        {
            "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{label}/{tag}/{n}")),
            "observed_at": OBSERVED,
            "source_id": source,
            "original_path": f"{source}/{label}-{tag}-{n}.csv",
            "sha256": sha_of(f"{label}/{tag}/{n}"),
            "size_bytes": 1,
        }
        for n in range(count)
    ]


def post_batch(server: LedgerServer, key: str, items: list[dict]) -> tuple[int, dict]:
    status, _, raw = server.handle(
        "POST",
        f"{API_PREFIX}/batch",
        {"Authorization": f"Bearer {key}"},
        json.dumps({"items": items}).encode(),
    )
    return status, json.loads(raw)


def write_lots(
    db_path: str, key: str, source: str, lots: int, size: int, out: Queue
) -> None:
    """Manda ``lots`` lotes de ``size`` itens e devolve os status e as contagens."""
    server = LedgerServer(db_path)
    results = []
    for lot in range(lots):
        status, body = post_batch(
            server, key, make_items(source, source, size, str(lot))
        )
        results.append((status, body.get("counts", {}).get("inserted", 0)))
    out.put(results)


def same_batch(
    db_path: str, key: str, items: list[dict], barrier: Barrier, rounds: int, out: Queue
) -> None:
    """Os dois processos mandam os mesmos itens, juntos, em cada rodada."""
    server = LedgerServer(db_path)
    results = []
    for number in range(rounds):
        barrier.wait(timeout=60)
        round_items = [
            {
                **i,
                "event_id": str(
                    uuid.uuid5(uuid.NAMESPACE_URL, f"{i['event_id']}/{number}")
                ),
                "original_path": f"{i['original_path']}-{number}",
                "sha256": sha_of(f"{i['sha256']}/{number}"),
            }
            for i in items
        ]
        status, body = post_batch(server, key, round_items)
        results.append(
            (
                status,
                [r["replayed"] for r in body.get("results", [])],
                [r["version_id"] for r in body.get("results", [])],
            )
        )
    out.put(results)


def die_inside_transaction(db_path: str) -> None:
    """Abre uma transação grande e morre sem confirmar nem desfazer."""
    conn = sqlite3.connect(db_path, isolation_level=None)
    conn.execute("BEGIN IMMEDIATE")
    for n in range(200):
        sha = sha_of(f"morto-{n}")
        conn.execute(
            "INSERT INTO artifact (sha256, size_bytes, first_seen_at, last_seen_at)"
            " VALUES (?, 1, '2026-01-01T00:00:00.000000Z', '2026-01-01T00:00:00.000000Z')",
            (sha,),
        )
    os._exit(7)
