"""Função de processo do teste de ``ensure_local_key`` concorrente."""

from __future__ import annotations

from multiprocessing.queues import Queue
from multiprocessing.synchronize import Barrier

from quantilica.runner.ledger.keys import HostKeys, ensure_local_key


def ensure_together(
    rounds: list[tuple[str, str]], barrier: Barrier, out: Queue
) -> None:
    """Chama ``ensure_local_key`` em cada rodada, em sincronia com os outros."""
    results: list[tuple[str, str]] = []
    for db_path, key_file in rounds:
        barrier.wait(timeout=60)
        try:
            text = ensure_local_key(
                HostKeys(db_path), key_file, "host-local", collect=("a", "b")
            )
            results.append(("ok", text))
        except Exception as exc:  # noqa: BLE001 - o teste relata qualquer falha
            results.append(("erro", f"{type(exc).__name__}: {exc}"))
    out.put(results)
