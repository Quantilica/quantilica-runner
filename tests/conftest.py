"""Fixtures compartilhadas da suíte."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from pathlib import Path

import pytest
from support.api import Api

from quantilica.runner import failure
from quantilica.runner.ledger import db
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--contract-target",
        default="embedded",
        choices=("embedded", "url", "both"),
        help="alvo da suíte de contrato: servidor embutido, URL de um portal ou os dois",
    )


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


@pytest.fixture
def server(db_path: str, clock: ManualClock) -> LedgerServer:
    """Servidor sobre o ledger novo, com relógio manual."""
    return LedgerServer(db_path, clock=clock)


@pytest.fixture
def key_a(db_path: str, clock: ManualClock) -> str:
    """Chave de coleta da fonte ``fonte-a``."""
    return HostKeys(db_path, clock=clock).create("host-a", collect=("fonte-a",))


@pytest.fixture
def key_b(db_path: str, clock: ManualClock) -> str:
    return HostKeys(db_path, clock=clock).create("host-b", collect=("fonte-b",))


@pytest.fixture
def api(server: LedgerServer, key_a: str) -> Api:
    return Api(server, key_a)


@pytest.fixture(autouse=True)
def no_systemd_scheduler(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nenhum teste inicia unidade: instanciar o ``SystemdScheduler`` falha."""

    def refuse(self: object, *args: object, **kwargs: object) -> None:
        raise AssertionError(
            "SystemdScheduler não pode ser instanciado em teste: "
            "injete um agendador falso"
        )

    monkeypatch.setattr(failure.SystemdScheduler, "__init__", refuse)
