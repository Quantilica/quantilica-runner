"""Entrada do servidor: o pedido, a leitura do corpo e a validação.

Aqui ficam o objeto ``Request`` que as rotas recebem, o ``Response`` que elas
devolvem, a leitura do corpo (400, 413, 422 com ``errors[].index``) e a validação
de parâmetros de caminho e de query com os modelos do contrato. Só este módulo e o
``dispatch`` falam o formato HTTP.

Os modelos do contrato são ``pydantic``; este módulo não o importa: o
``ValidationError`` do ``pydantic`` é um ``ValueError`` com ``errors()``, e é por
essa interface que ele é tratado.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from quantilica.core.ledger_contract import Limits

from .clock import Clock, from_db
from .errors import LedgerProblem

#: ``detail`` fixo do 422 de parâmetros (o mesmo do portal).
QUERY_DETAIL = "Um ou mais parâmetros da requisição são inválidos."


@dataclass(frozen=True)
class Request:
    """O que uma rota recebe: o pedido já separado e as dependências do servidor."""

    method: str
    path: str
    headers: Mapping[str, str]
    body: bytes
    query: Mapping[str, str]
    params: Mapping[str, str]
    clock: Clock
    limits: Limits
    actor: str | None = None
    db_path: str = ""
    cache_busy_timeout_ms: int = 200

    def header(self, name: str) -> str | None:
        """Valor de um cabeçalho, sem diferenciar maiúsculas."""
        wanted = name.lower()
        for key, value in self.headers.items():
            if key.lower() == wanted:
                return value
        return None


@dataclass
class Response:
    """Resposta de uma rota: status, corpo JSON (ou ``None``) e cabeçalhos."""

    status: int = 200
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)


# --- erros de entrada ----------------------------------------------------------


def bad_request(detail: str) -> LedgerProblem:
    """400: o corpo não tem a forma esperada."""
    return LedgerProblem(
        400, type="bad-request", title="Payload inválido", detail=detail
    )


def invalid(
    detail: str, *, title: str = "Dados inválidos", **extra: Any
) -> LedgerProblem:
    """422: dados inválidos (``title`` próprio no 422 de query e de caminho)."""
    return LedgerProblem(
        422,
        type="validation-error",
        title=title,
        detail=detail,
        **extra,
    )


class NulProblem(LedgerProblem):
    """422 de NUL em texto de caminho ou de query.

    No portal esse erro vem depois da validação do framework e do corpo; uma rota
    que valida mais de uma coisa o adia com este tipo.
    """


def nul_problem(name: str) -> NulProblem:
    """O 422 de NUL de ``name``."""
    return NulProblem(
        422,
        type="validation-error",
        title="Dados inválidos",
        detail=f"{name}: não pode conter o caractere NUL (\\x00).",
    )


def payload_too_large(limit: int, label: str) -> LedgerProblem:
    """413: corpo acima do limite em bytes."""
    return LedgerProblem(
        413,
        type="payload-too-large",
        title="Payload grande demais",
        detail=f"O corpo excede o limite de {limit} bytes para {label}.",
    )


def batch_too_large(key: str, maximum: int, count: int) -> LedgerProblem:
    """413: mais itens do que o lote aceita."""
    return LedgerProblem(
        413,
        type="batch-too-large",
        title="Lote grande demais",
        detail=f'"{key}" aceita até {maximum} itens por chamada ({count}).',
        limit=maximum,
    )


def no_nul(value: str, field_name: str) -> str:
    """Texto que vai ao banco não pode ter NUL (``length()`` e JSON o truncam)."""
    if "\x00" in value:
        raise nul_problem(field_name)
    return value


# --- datas no fio --------------------------------------------------------------


def wire_datetime(text: str | None) -> str | None:
    """Data do banco no formato do fio: ISO 8601 UTC com ``Z``.

    A fração de segundo só aparece quando existe (como o ``isoformat`` do portal).
    """
    if text is None:
        return None
    return from_db(text).isoformat().replace("+00:00", "Z")


def iso_offset(text: str) -> str:
    """Data do banco como ``isoformat`` com ``+00:00`` (usada em mensagens)."""
    return from_db(text).isoformat()


# --- corpo ---------------------------------------------------------------------


def read_body(request: Request, label: str, *, limit: int | None = None) -> bytes:
    """Corpo do pedido, ou 413 se passa do limite de bytes."""
    maximum = request.limits.batch_max_payload_bytes if limit is None else limit
    if len(request.body) > maximum:
        raise payload_too_large(maximum, label)
    return request.body


def json_of(raw: bytes) -> Any:
    """Decodifica o JSON do corpo; 400 se malformado."""
    try:
        return json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise bad_request("JSON malformado.") from exc


def _errors_of(exc: ValueError) -> list[dict[str, Any]]:
    errors = getattr(exc, "errors", None)
    if errors is None:
        raise exc
    return list(errors(include_input=False, include_url=False))


def parse_object[M](raw: bytes, model: type[M]) -> M:
    """Valida o corpo inteiro contra um modelo; 422 com os campos que falharam."""
    doc = json_of(raw)
    try:
        return model.model_validate(doc)  # type: ignore[attr-defined]
    except ValueError as exc:
        found = [
            {"field": ".".join(str(p) for p in e["loc"]), "message": e["msg"]}
            for e in _errors_of(exc)
        ]
        first = found[0]
        raise invalid(
            f"{len(found)} problema(s); primeiro: {first['field'] or '(corpo)'}: "
            f"{first['message']}.",
            errors=found[:20],
        ) from exc


def parse_items[M](
    raw: bytes, key: str, model: type[M], *, maximum: int, max_errors: int = 20
) -> list[M]:
    """Valida ``{key: [itens]}`` item a item.

    Qualquer erro é 422 com o índice do item e nada é gravado.
    """
    doc = json_of(raw)
    if not isinstance(doc, dict) or set(doc) != {key}:
        raise bad_request(f'O corpo deve ser um objeto com a única chave "{key}".')
    items = doc[key]
    if not isinstance(items, list) or not items:
        raise bad_request(f'"{key}" deve ser uma lista com ao menos 1 item.')
    if len(items) > maximum:
        raise batch_too_large(key, maximum, len(items))
    ready: list[M] = []
    errors: list[dict[str, Any]] = []
    for index, item in enumerate(items):
        try:
            ready.append(model.model_validate(item))  # type: ignore[attr-defined]
        except ValueError as exc:
            for e in _errors_of(exc):
                name = ".".join(str(p) for p in e["loc"])
                errors.append({"index": index, "field": name, "message": e["msg"]})
    if errors:
        first = errors[0]
        raise invalid(
            f"{len(errors)} problema(s); primeiro: {key}[{first['index']}]"
            f".{first['field'] or '(item)'}: {first['message']}. "
            "Nada foi gravado.",
            errors=errors[:max_errors],
        )
    return ready


# --- query e caminho -----------------------------------------------------------

_NUL_MESSAGE = re.compile(r"NUL")


def parse_params[M](
    model: type[M], values: Mapping[str, str], *, where: str = "query"
) -> M:
    """Valida parâmetros de query (``where="query"``) ou de caminho (``"path"``).

    O erro sai no formato do portal: 422 com ``errors`` de ``loc``, ``msg`` e
    ``type``. NUL é a exceção: o portal o recusa por ``sem_nul``, depois da
    validação do framework e com o formato de erro de dados; por isso só sai quando
    não há outro erro de tipo ou de tamanho, e como ``NulProblem``.
    """
    try:
        return model.model_validate(dict(values))  # type: ignore[attr-defined]
    except ValueError as exc:
        raw_errors = _errors_of(exc)
        others = [e for e in raw_errors if not _NUL_MESSAGE.search(str(e["msg"]))]
        if not others:
            e = raw_errors[0]
            raise nul_problem(str(e["loc"][-1]) if e["loc"] else where) from exc
        errors = [
            {
                "loc": [where, *e["loc"]],
                "msg": e["msg"],
                "type": e["type"],
            }
            for e in others
        ]
        raise invalid(QUERY_DETAIL, title="Erro de validação", errors=errors) from exc
