"""Falha, repetição e agendamento."""

from __future__ import annotations

import pytest

from quantilica.runner.failure import SystemdScheduler


def test_systemd_scheduler_cannot_be_instantiated_in_tests() -> None:
    with pytest.raises(AssertionError, match="SystemdScheduler"):
        SystemdScheduler()
