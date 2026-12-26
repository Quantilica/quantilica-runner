"""Códigos de saída do ``run`` e o resultado que cada um representa."""

from __future__ import annotations

import signal

OK = 0
FAILED = 1
USAGE = 2
PARTIAL = 3
REBUILD_PENDING = 20
NOT_RUN = 75
CONFIG = 78
TIMEOUT = 124
SIGHUP = 128 + int(signal.SIGHUP)
SIGINT = 128 + int(signal.SIGINT)
SIGTERM = 128 + int(signal.SIGTERM)

#: Códigos que a unidade do systemd trata como sucesso (``SuccessExitStatus``).
SUCCESS_EXIT_STATUS = (PARTIAL, REBUILD_PENDING, NOT_RUN)
SIGNAL_EXITS = (SIGHUP, SIGINT, SIGTERM)

#: Valores possíveis de ``resultado`` no resumo.
RESULTS = (
    "ok",
    "parcial",
    "falha",
    "pulada",
    "adiada",
    "tempo_limite",
    "interrompida",
    "config",
    "reconstrucao",
)

_RESULT_OF_EXIT = {
    OK: "ok",
    PARTIAL: "parcial",
    REBUILD_PENDING: "reconstrucao",
    NOT_RUN: "adiada",
    CONFIG: "config",
    TIMEOUT: "tempo_limite",
    SIGHUP: "interrompida",
    SIGINT: "interrompida",
    SIGTERM: "interrompida",
}

_MEANING = {
    OK: "ok",
    FAILED: "falha do fetcher, do registro, da conversão ou da auditoria",
    USAGE: "uso da linha de comando",
    PARTIAL: "sync parcial",
    REBUILD_PENDING: "reconstrução pedida e ainda não confirmada",
    NOT_RUN: "não executou ou foi encerrada",
    CONFIG: "configuração inválida",
    TIMEOUT: "tempo limite",
    SIGHUP: "encerrada por SIGHUP",
    SIGINT: "encerrada por SIGINT",
    SIGTERM: "encerrada por SIGTERM",
}


def signal_exit(signum: int) -> int:
    """Código de saída de uma rodada encerrada pelo sinal ``signum``."""
    return 128 + signum


def result_of(exit_code: int) -> str:
    """Resultado padrão de um código de saída.

    Sobreposição e guarda do disparo empilhado saem com 0 mas valem ``pulada``:
    quem as decide passa esse resultado direto ao resumo.
    """
    return _RESULT_OF_EXIT.get(exit_code, "falha")


def describe(exit_code: int) -> str:
    """Texto curto do sentido do código."""
    return _MEANING.get(exit_code, f"código {exit_code}")
