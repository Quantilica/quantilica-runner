"""Função de processo do teste de volume por HTTP (``spawn``)."""

from __future__ import annotations

import json
import time
from typing import Any

from quantilica.runner.ledger import plan
from quantilica.runner.ledger.dispatch import API_PREFIX, LedgerServer
from support.plan_workers import peak_kib


def read_current(db_path: str, key: str, source: str) -> dict[str, Any]:
    """Uma rodada: lê a primeira página das vigentes e conta ``select_current``."""
    calls: list[int] = []
    original = plan.select_current

    def spy(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        return original(*args, **kwargs)

    plan.select_current = spy
    server = LedgerServer(db_path)
    started = time.perf_counter()
    status, headers, raw = server.handle(
        "GET",
        f"{API_PREFIX}/sources/{source}/current?limit=5000",
        {"Authorization": f"Bearer {key}"},
        b"",
    )
    elapsed = time.perf_counter() - started
    body = json.loads(raw)
    return {
        "status": status,
        "calls": len(calls),
        "signature": body["signature"],
        "rows": len(body["data"]),
        "elapsed": elapsed,
        "peak_kib": peak_kib(),
    }
