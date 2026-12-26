"""Relógio injetável e formato de data do armazenamento.

Toda data do banco é texto de largura fixa ``AAAA-MM-DDTHH:MM:SS.ffffffZ`` (27
caracteres, UTC). Com largura fixa a ordem do texto é a ordem do tempo; sem ela,
``...:00Z`` ordenaria depois de ``...:00.500000Z``. Este módulo é o único lugar
que formata e lê esse texto.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Protocol

DB_DATETIME_LENGTH = 27
_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
_DB_SHAPE = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z", re.ASCII)


class Clock(Protocol):
    """Fonte de tempo do servidor."""

    def now(self) -> datetime:
        """Instante atual, com fuso."""
        ...


class SystemClock:
    """Relógio do sistema, em UTC."""

    def now(self) -> datetime:
        return datetime.now(UTC)


class ManualClock:
    """Relógio controlado à mão, para testes: ``advance`` move o instante."""

    def __init__(self, start: datetime | None = None) -> None:
        self._now = start or datetime(2026, 1, 1, tzinfo=UTC)

    def now(self) -> datetime:
        return self._now

    def advance(self, **kwargs: float) -> datetime:
        self._now += timedelta(**kwargs)
        return self._now


def to_db(value: datetime) -> str:
    """Formata um ``datetime`` com fuso no texto de largura fixa, em UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime sem fuso não pode ir ao banco")
    return value.astimezone(UTC).strftime(_FORMAT)


def from_db(text: str) -> datetime:
    """Lê o texto de largura fixa de volta para um ``datetime`` em UTC."""
    if len(text) != DB_DATETIME_LENGTH or _DB_SHAPE.fullmatch(text) is None:
        raise ValueError(f"data do banco fora do formato: {text!r}")
    # ``fromisoformat`` é cerca de 20 vezes mais rápido que ``strptime`` e o
    # plano lê centenas de milhares de datas por reconstrução.
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def now_db(clock: Clock) -> str:
    """Instante atual do relógio, já no formato do banco."""
    return to_db(clock.now())
