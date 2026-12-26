"""Função de processo do teste de execuções e concessões concorrentes."""

from __future__ import annotations

import json
from multiprocessing.queues import Queue
from multiprocessing.synchronize import Barrier

from quantilica.runner.ledger.dispatch import API_PREFIX, LedgerServer


def contend(
    db_path: str,
    key: str,
    label: str,
    uids: list[str],
    barrier: Barrier,
    out: Queue,
) -> None:
    """Em cada rodada, abre a mesma execução e disputa a mesma concessão."""
    server = LedgerServer(db_path)
    headers = {"Authorization": f"Bearer {key}"}
    results: list[tuple[int, int, str]] = []
    for number, uid in enumerate(uids):
        barrier.wait(timeout=60)
        run = server.handle(
            "POST",
            f"{API_PREFIX}/runs",
            headers,
            json.dumps({"run_uid": uid, "fetcher": label, "command": "c"}).encode(),
        )
        lease = server.handle(
            "POST",
            f"{API_PREFIX}/leases",
            headers,
            json.dumps({"name": f"disputa-{number}", "holder": label}).encode(),
        )
        created = json.loads(run[2]).get("created") if run[0] < 300 else None
        results.append((run[0], lease[0], str(created)))
    out.put(results)
