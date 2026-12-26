"""Fixtures compartilhadas da suíte."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from pathlib import Path

import pytest

from quantilica.runner.ledger import db
from quantilica.runner.ledger.clock import ManualClock


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def db_path(tmp_path: Path) -> str:
    """Caminho de um ledger novo e já criado (esquema na versão atual)."""
    path = str(tmp_path / "ledger.db")
    db.open_ledger(path)
    return path


@pytest.fixture
def conn(db_path: str) -> Iterator[sqlite3.Connection]:
    connection = db.connect(db_path)
    try:
        yield connection
    finally:
        connection.close()
