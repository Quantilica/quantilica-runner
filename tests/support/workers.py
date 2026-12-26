"""Funções de processo para os testes de concorrência entre processos."""

from __future__ import annotations

from multiprocessing.queues import Queue
from multiprocessing.synchronize import Barrier

from quantilica.runner.ledger import db


def open_together(paths: list[str], barrier: Barrier, out: Queue) -> None:
    """Abre cada caminho em sincronia com os outros processos; põe os erros em ``out``."""
    errors: list[str] = []
    for path in paths:
        barrier.wait(timeout=60)
        try:
            db.open_ledger(path)
        except Exception as exc:  # noqa: BLE001 - o teste relata qualquer falha
            errors.append(f"{path}: {type(exc).__name__}: {exc}")
    out.put(errors)
