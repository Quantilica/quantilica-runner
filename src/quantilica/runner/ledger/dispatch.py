"""Despacho: a tabela de rotas e o ``LedgerServer.handle``.

``handle(method, target, headers, body)`` devolve ``(status, cabeçalhos, corpo)``
sem framework web. A ordem é a do portal: rota e método (404 e 405), depois a
autenticação, depois os parâmetros de caminho e de query e só então o corpo.

Cada rota é uma função ``(conn, caller, request) -> Response`` num módulo próprio
(``runs.open_run``, ``batch.write_batch``, ...). A tabela guarda o nome do módulo e
da função e os resolve na primeira vez: rota cujo módulo ainda não existe responde
501 ``not-implemented``. Assim cada pacote só acrescenta o seu módulo.
"""

from __future__ import annotations

import importlib
import json
import logging
import re
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, unquote, urlsplit

from quantilica.core.ledger_contract import DEFAULT_LIMITS, Limits

from . import auth, db
from .auth import Caller, Route
from .clock import Clock, SystemClock
from .entry import Request, Response, payload_too_large
from .errors import PROBLEM_MEDIA_TYPE, LedgerProblem

log = logging.getLogger(__name__)

#: Prefixo das rotas do contrato.
API_PREFIX = "/api/v2/admin/ingest"

Handler = Callable[[sqlite3.Connection, Caller, Request], Response]

#: ``(número, método, modelo do caminho, módulo, função)``; o modelo é relativo a
#: ``API_PREFIX`` e ``{nome:path}`` casa o resto do caminho, com barras.
ROUTE_TABLE: tuple[tuple[Route, str, str, str, str], ...] = (
    (Route.OPEN_RUN, "POST", "/runs", "runs", "open_run"),
    (Route.CLOSE_RUN, "PATCH", "/runs/{run_uid}", "runs", "close_run"),
    (Route.BATCH_PLAN, "POST", "/batch/plan", "batch_plan", "plan_batch"),
    (Route.BATCH, "POST", "/batch", "batch", "write_batch"),
    (Route.LEASE_ACQUIRE, "POST", "/leases", "leases", "acquire"),
    (Route.LEASE_RENEW, "PUT", "/leases/{name:path}", "leases", "renew"),
    (Route.LEASE_RELEASE, "DELETE", "/leases/{name:path}", "leases", "release"),
    (Route.LEASE_LIST, "GET", "/leases", "leases", "list_leases"),
    (Route.PLAN_LOOKUP, "POST", "/plan/lookup", "reads", "lookup"),
    (Route.PLAN_ACROSS, "GET", "/plan", "reads", "plan_across"),
    (Route.SOURCE_PLAN, "GET", "/sources/{source_id}/plan", "reads", "source_plan"),
    (Route.CURRENT_MANY, "GET", "/current", "reads", "current_many"),
    (
        Route.CURRENT_ONE,
        "GET",
        "/sources/{source_id}/current",
        "reads",
        "current_one",
    ),
    (Route.LATEST_VERSION, "GET", "/versions/latest", "reads", "latest_version"),
    (Route.ORPHANS, "GET", "/orphans", "reads", "orphans"),
    (Route.EXCLUSIONS_LIST, "GET", "/exclusions", "policy", "list_exclusions"),
    (
        Route.EXCLUSION_SHA_PUT,
        "PUT",
        "/exclusions/sha/{sha256}",
        "policy",
        "put_sha_exclusion",
    ),
    (
        Route.EXCLUSION_SHA_DELETE,
        "DELETE",
        "/exclusions/sha/{sha256}",
        "policy",
        "delete_sha_exclusion",
    ),
    (
        Route.EXCLUSION_PATH_PUT,
        "PUT",
        "/exclusions/path",
        "policy",
        "put_path_exclusion",
    ),
    (
        Route.EXCLUSION_PATH_DELETE,
        "DELETE",
        "/exclusions/path",
        "policy",
        "delete_path_exclusion",
    ),
    (Route.EXCEPTIONS_LIST, "GET", "/exceptions", "policy", "list_exceptions"),
    (Route.EXCEPTION_PUT, "POST", "/exceptions", "policy", "put_exception"),
    (Route.EXCEPTION_DELETE, "DELETE", "/exceptions", "policy", "delete_exception"),
    (
        Route.EXCEPTIONS_IMPORT,
        "POST",
        "/exceptions/import",
        "policy",
        "import_exceptions",
    ),
    (Route.RUN_GET, "GET", "/runs/{run_uid}", "runs", "get_run"),
)

_PLACEHOLDER = re.compile(r"\{(\w+)(?::(path))?\}")


@dataclass(frozen=True)
class ExtraRoute:
    """Rota acrescentada por quem monta o servidor (os testes, em geral)."""

    method: str
    template: str
    handler: Handler


@dataclass(frozen=True)
class _Entry:
    method: str
    pattern: re.Pattern[str]
    route: Route | None
    module: str | None
    function: str | None
    handler: Handler | None = None


def _compile(template: str) -> re.Pattern[str]:
    out = ""
    last = 0
    for match in _PLACEHOLDER.finditer(template):
        out += re.escape(template[last : match.start()])
        name, kind = match.groups()
        out += f"(?P<{name}>.+)" if kind == "path" else f"(?P<{name}>[^/]+)"
        last = match.end()
    out += re.escape(template[last:])
    return re.compile(f"{out}$")


def not_found() -> LedgerProblem:
    """404 de rota inexistente (o mesmo texto do framework do portal)."""
    return LedgerProblem(
        404, type="not-found", title="Recurso não encontrado", detail="Not Found"
    )


def method_not_allowed(allowed: Iterable[str]) -> LedgerProblem:
    """405 com ``Allow``."""
    return LedgerProblem(
        405,
        type="method-not-allowed",
        title="Método não permitido",
        detail="Method Not Allowed",
        headers={"Allow": ", ".join(sorted(set(allowed)))},
    )


def not_implemented() -> LedgerProblem:
    """501: rota da tabela cujo módulo ainda não existe."""
    return LedgerProblem(
        501,
        type="not-implemented",
        title="Não implementado",
        detail="Esta rota ainda não está implementada neste servidor.",
    )


def _clean_actor(declared: str | None) -> str | None:
    """``X-Actor`` limpo como o portal faz: só letras, ``@``, ``.``, ``-``, espaço."""
    cleaned = re.sub(r"[^\w@.\- ]", "", (declared or "").strip())[:80].strip()
    return cleaned or None


def _resolve(entry: _Entry) -> Handler | None:
    if entry.handler is not None:
        return entry.handler
    assert entry.module is not None and entry.function is not None
    name = f"{__package__}.{entry.module}"
    try:
        module = importlib.import_module(name)
    except ModuleNotFoundError as exc:
        if exc.name == name:
            return None
        raise
    return getattr(module, entry.function)


class LedgerServer:
    """Servidor do ledger sobre um arquivo SQLite, sem framework web."""

    def __init__(
        self,
        db_path: str,
        *,
        clock: Clock | None = None,
        limits: Limits = DEFAULT_LIMITS,
        busy_timeout_ms: int = db.DEFAULT_BUSY_TIMEOUT_MS,
        extra_routes: Iterable[ExtraRoute] = (),
    ) -> None:
        self.db_path = db_path
        self.clock: Clock = clock or SystemClock()
        self.limits = limits
        self.busy_timeout_ms = busy_timeout_ms
        db.open_ledger(db_path, busy_timeout_ms=busy_timeout_ms)
        self._entries = [
            _Entry(method, _compile(template), route, module, function)
            for route, method, template, module, function in ROUTE_TABLE
        ]
        self._entries += [
            _Entry(r.method.upper(), _compile(r.template), None, None, None, r.handler)
            for r in extra_routes
        ]

    # --- roteamento ---------------------------------------------------------

    def _match(self, relative: str, method: str) -> tuple[_Entry, dict[str, str]]:
        allowed: list[str] = []
        for entry in self._entries:
            found = entry.pattern.match(relative)
            if found is None:
                continue
            if entry.method == method:
                return entry, found.groupdict()
            allowed.append(entry.method)
        if allowed:
            raise method_not_allowed(allowed)
        raise not_found()

    # --- pedido -------------------------------------------------------------

    def handle(
        self,
        method: str,
        target: str,
        headers: Mapping[str, str] | None = None,
        body: bytes = b"",
    ) -> tuple[int, dict[str, str], bytes]:
        """Atende um pedido e devolve ``(status, cabeçalhos, corpo)``."""
        headers = headers or {}
        parts = urlsplit(target)
        path = unquote(parts.path)
        try:
            response = self._serve(method.upper(), path, parts.query, headers, body)
        except Exception as exc:  # noqa: BLE001 - toda falha vira Problem Details
            problem = db.translate_error(exc)
            return self._problem(problem, path)
        return self._render(response)

    @property
    def max_body_bytes(self) -> int:
        """Maior corpo aceito (o adaptador de rede recusa antes de ler)."""
        return self.limits.batch_max_payload_bytes

    def reject(
        self, problem: LedgerProblem, target: str
    ) -> tuple[int, dict[str, str], bytes]:
        """Resposta de uma recusa feita antes de ler o corpo (413, 411, 400)."""
        return self._problem(problem, unquote(urlsplit(target).path))

    def reject_oversize(self, target: str) -> tuple[int, dict[str, str], bytes]:
        """O 413 de corpo grande demais, para quem o recusa sem ler o corpo."""
        return self.reject(payload_too_large(self.max_body_bytes, "o pedido"), target)

    def _serve(
        self,
        method: str,
        path: str,
        raw_query: str,
        headers: Mapping[str, str],
        body: bytes,
    ) -> Response:
        if path != API_PREFIX and not path.startswith(API_PREFIX + "/"):
            raise not_found()
        entry, params = self._match(path[len(API_PREFIX) :], method)
        conn = db.connect(self.db_path, busy_timeout_ms=self.busy_timeout_ms)
        try:
            caller = auth.authenticate(conn, headers)
            handler = _resolve(entry)
            if handler is None:
                raise not_implemented()
            actor = None
            for key, value in headers.items():
                if key.lower() == "x-actor":
                    actor = _clean_actor(value)
            request = Request(
                method=method,
                path=path,
                headers=headers,
                body=body,
                query=dict(parse_qsl(raw_query, keep_blank_values=True)),
                params=params,
                clock=self.clock,
                limits=self.limits,
                actor=actor,
                db_path=self.db_path,
            )
            return handler(conn, caller, request)
        finally:
            conn.close()

    # --- resposta -----------------------------------------------------------

    @staticmethod
    def _render(response: Response) -> tuple[int, dict[str, str], bytes]:
        headers = dict(response.headers)
        if response.body is None:
            return response.status, headers, b""
        headers.setdefault("Content-Type", "application/json")
        return response.status, headers, _dump(response.body)

    @staticmethod
    def _problem(
        problem: LedgerProblem, instance: str
    ) -> tuple[int, dict[str, str], bytes]:
        headers = dict(problem.headers)
        headers["Content-Type"] = PROBLEM_MEDIA_TYPE
        return problem.status, headers, _dump(problem.body(instance))


def _dump(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
