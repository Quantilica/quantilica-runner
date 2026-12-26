"""Classificação de falha, política de repetição e agendamento da repetição.

Este módulo tem a única peça do pacote que inicia uma unidade do systemd
(``SystemdScheduler``); os testes nunca a instanciam.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol


class Scheduler(Protocol):
    """Agenda a repetição de uma fonte."""

    def schedule(
        self,
        fonte: str,
        apos: str,
        unit: str,
        env: Mapping[str, str],
        argv: Sequence[str],
        properties: Mapping[str, str],
    ) -> bool: ...


class SystemdScheduler:
    """Agenda a repetição como unidade transitória do systemd do usuário."""

    def __init__(self, systemd_run: str = "systemd-run") -> None:
        self.systemd_run = systemd_run
