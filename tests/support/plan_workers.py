"""Funções de processo para os testes do cache do plano (``spawn``)."""

from __future__ import annotations

import resource
import time
from typing import Any

from quantilica.runner.ledger import db, plan


def peak_kib() -> int:
    """Pico de memória residente deste processo (``VmHWM``, zerado no ``exec``).

    ``ru_maxrss`` herda o pico do processo que fez o ``fork``, então só serve de
    reserva onde ``/proc`` não existe.
    """
    try:
        with open("/proc/self/status") as status:
            for line in status:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def resolve_counting(db_path: str, source: str, across: bool = False) -> dict[str, Any]:
    """Resolve um escopo e conta as chamadas a ``select_current`` neste processo."""
    calls = []
    original = plan.select_current

    def spy(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        return original(*args, **kwargs)

    plan.select_current = spy
    conn = db.connect(db_path)
    try:
        started = time.perf_counter()
        resolved = plan.resolve(conn, [source], across=across)
        elapsed = time.perf_counter() - started
        return {
            "calls": len(calls),
            "cached": resolved.cached,
            "signature": resolved.signature,
            "elapsed": elapsed,
            "peak_kib": peak_kib(),
        }
    finally:
        conn.close()
