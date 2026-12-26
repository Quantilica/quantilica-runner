"""Códigos de saída do ``run`` e o resultado que cada um representa."""

from __future__ import annotations

import enum
import signal


class ExitCode(enum.IntEnum):
    """Códigos de saída do ``run``."""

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


class Result(enum.StrEnum):
    """Resultados finais de uma rodada, como o resumo e o histórico os gravam."""

    OK = "ok"
    PARTIAL = "parcial"
    FAILED = "falhou"
    TIMEOUT = "timeout"
    SKIPPED = "pulada"
    POSTPONED = "adiada"
    INTERRUPTED = "interrompida"
    CONFIRMATION_PENDING = "pendente_confirmacao"


OK = ExitCode.OK
FAILED = ExitCode.FAILED
USAGE = ExitCode.USAGE
PARTIAL = ExitCode.PARTIAL
REBUILD_PENDING = ExitCode.REBUILD_PENDING
NOT_RUN = ExitCode.NOT_RUN
CONFIG = ExitCode.CONFIG
TIMEOUT = ExitCode.TIMEOUT
SIGHUP = ExitCode.SIGHUP
SIGINT = ExitCode.SIGINT
SIGTERM = ExitCode.SIGTERM

#: Códigos que a unidade do systemd trata como sucesso (``SuccessExitStatus``).
SUCCESS_EXIT_STATUS = (PARTIAL, REBUILD_PENDING, NOT_RUN)
SIGNAL_EXITS = (SIGHUP, SIGINT, SIGTERM)

#: Valores possíveis de ``resultado`` no resumo.
RESULTS = tuple(str(r) for r in Result)

_RESULT_OF_EXIT: dict[ExitCode, Result] = {
    OK: Result.OK,
    PARTIAL: Result.PARTIAL,
    REBUILD_PENDING: Result.CONFIRMATION_PENDING,
    NOT_RUN: Result.POSTPONED,
    TIMEOUT: Result.TIMEOUT,
    SIGHUP: Result.INTERRUPTED,
    SIGINT: Result.INTERRUPTED,
    SIGTERM: Result.INTERRUPTED,
}

_MEANING: dict[ExitCode, str] = {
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


def result_of(exit_code: int) -> Result:
    """Resultado padrão de um código de saída.

    Configuração inválida e qualquer outro código desconhecido valem ``falhou``.
    Sobreposição e guarda do disparo empilhado saem com 0 mas valem ``pulada``:
    quem as decide passa esse resultado direto ao resumo.
    """
    try:
        return _RESULT_OF_EXIT.get(ExitCode(exit_code), Result.FAILED)
    except ValueError:
        return Result.FAILED


def describe(exit_code: int) -> str:
    """Texto curto do sentido do código."""
    try:
        return _MEANING[ExitCode(exit_code)]
    except (ValueError, KeyError):
        return f"código {exit_code}"
