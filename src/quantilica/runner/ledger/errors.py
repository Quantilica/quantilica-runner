"""Erros do servidor do ledger, no formato Problem Details (RFC 9457)."""

from __future__ import annotations

from typing import Any

PROBLEM_TYPE_BASE = "https://docs.quantilica.com/problems/"
PROBLEM_MEDIA_TYPE = "application/problem+json"


class LedgerProblem(Exception):
    """Recusa do servidor que vira um corpo ``application/problem+json``."""

    def __init__(
        self,
        status: int,
        *,
        type: str,
        title: str,
        detail: str | None = None,
        headers: dict[str, str] | None = None,
        **extra: Any,
    ) -> None:
        super().__init__(detail or title)
        self.status = status
        self.type = type
        self.title = title
        self.detail = detail
        self.headers = dict(headers or {})
        self.extra = extra

    def body(self, instance: str | None = None) -> dict[str, Any]:
        """Corpo do problema: ``type``, ``title``, ``status``, ``detail``, extras."""
        body: dict[str, Any] = {
            "type": PROBLEM_TYPE_BASE + self.type,
            "title": self.title,
            "status": self.status,
            "detail": self.detail or self.title,
        }
        if instance is not None:
            body["instance"] = instance
        body.update(self.extra)
        return body


def service_unavailable(
    detail: str,
    *,
    retry_after: int = 2,
    title: str = "Serviço indisponível",
    **extra: Any,
) -> LedgerProblem:
    """503 com ``Retry-After``: o cliente guarda o evento e repete depois."""
    return LedgerProblem(
        503,
        type="service-unavailable",
        title=title,
        detail=detail,
        headers={"Retry-After": str(retry_after)},
        **extra,
    )


def internal_error() -> LedgerProblem:
    """500 sem o texto da exceção original (defeito do servidor)."""
    return LedgerProblem(
        500,
        type="internal-error",
        title="Erro interno do servidor",
        detail="Ocorreu um erro inesperado. Tente novamente mais tarde.",
    )


class SchemaTooNew(LedgerProblem):
    """O arquivo tem esquema mais novo que o do programa: sem volta, atualize."""

    def __init__(self, file_version: int, program_version: int) -> None:
        super().__init__(
            503,
            type="service-unavailable",
            title="Serviço indisponível",
            detail=(
                f"O ledger está na versão de esquema {file_version} e este "
                f"programa conhece até a {program_version}. Atualize o "
                "quantilica-runner; nada foi gravado."
            ),
            headers={"Retry-After": "30"},
        )
        self.file_version = file_version
        self.program_version = program_version


class NotALedger(RuntimeError):
    """O arquivo existe, mas não é um ledger (outro ``application_id`` ou tabelas)."""
