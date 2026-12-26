"""Autenticação pelo cabeçalho e matriz de autorização por rota.

``authenticate`` descobre quem chama; ``authorize`` é uma função pura que diz se
aquela chave pode fazer aquilo, a partir de fatos que a rota já leu do pedido.
Os números das rotas são os da tabela do desenho (``Route``).
"""

from __future__ import annotations

import hmac
import json
import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any

from .clock import Clock, to_db
from .errors import LedgerProblem
from .keys import hash_secret, parse_key

#: Hash de mentira: um id desconhecido compara contra ele, para a resposta e o
#: tempo não revelarem se o id existe.
_DUMMY_HASH = hash_secret("chave-inexistente")
_FORBIDDEN_DETAIL = "Chave de API administrativa inválida."


def unauthorized() -> LedgerProblem:
    """401: nenhuma credencial no pedido."""
    return LedgerProblem(
        401,
        type="unauthorized",
        title="Não autorizado",
        detail="Header de autorização ausente.",
        headers={"WWW-Authenticate": "Bearer"},
    )


def forbidden(detail: str = _FORBIDDEN_DETAIL, **extra: Any) -> LedgerProblem:
    """403."""
    return LedgerProblem(
        403, type="forbidden", title="Acesso negado", detail=detail, **extra
    )


def not_configured() -> LedgerProblem:
    """503: o banco não tem nenhuma chave cadastrada."""
    return LedgerProblem(
        503,
        type="admin-api-not-configured",
        title="API administrativa indisponível",
        detail=(
            "Rotas administrativas da API estão desabilitadas: "
            "chave de administração não configurada."
        ),
    )


def conflict(detail: str, **extra: Any) -> LedgerProblem:
    """409."""
    return LedgerProblem(409, type="conflict", title="Conflito", detail=detail, **extra)


@dataclass(frozen=True)
class Caller:
    """Quem chama: a chave autenticada e as listas dela."""

    key_id: str
    name: str
    policy: bool = False
    collect: frozenset[str] = frozenset()
    convert: frozenset[str] = frozenset()


def _bearer(headers: Mapping[str, str]) -> str | None:
    """Valor de ``Authorization: Bearer <valor>``; ``None`` se não há credencial.

    Cabeçalho presente em outra forma devolve uma string vazia (credencial
    malformada, que vira 403).
    """
    raw = None
    for key, value in headers.items():
        if key.lower() == "authorization":
            raw = value.strip()
            break
    if not raw:
        return None
    scheme, _, rest = raw.partition(" ")
    if scheme.lower() != "bearer" or not rest.strip():
        return ""
    return rest.strip()


def authenticate(conn: sqlite3.Connection, headers: Mapping[str, str]) -> Caller:
    """Identifica a chave do pedido ou levanta 401, 403 ou 503.

    Malformada, desconhecida, com segredo errado e revogada dão o mesmo 403.
    """
    if conn.execute("SELECT 1 FROM host_key LIMIT 1").fetchone() is None:
        raise not_configured()
    credential = _bearer(headers)
    if credential is None:
        raise unauthorized()
    parsed = parse_key(credential)
    key_id, secret = parsed if parsed else ("", "")
    row = conn.execute(
        "SELECT id, name, secret_hash, policy, revoked_at FROM host_key WHERE id = ?",
        (key_id,),
    ).fetchone()
    stored = row[2] if row is not None else _DUMMY_HASH
    matches = hmac.compare_digest(hash_secret(secret), stored)
    if parsed is None or row is None or not matches or row[4] is not None:
        raise forbidden()
    return _load_caller(conn, row[0], row[1], bool(row[3]))


def _load_caller(
    conn: sqlite3.Connection, key_id: str, name: str, policy: bool
) -> Caller:
    sources = conn.execute(
        "SELECT source_id, role FROM host_key_source WHERE key_id = ? AND active = 1",
        (key_id,),
    ).fetchall()
    return Caller(
        key_id=key_id,
        name=name,
        policy=policy,
        collect=frozenset(s for s, role in sources if role == "collect"),
        convert=frozenset(s for s, role in sources if role == "convert"),
    )


def recheck(conn: sqlite3.Connection, caller: Caller) -> Caller:
    """Reconfere a chave dentro da transação de escrita, já com a trava.

    A autenticação leu a chave antes do ``BEGIN IMMEDIATE``; quem esperou a trava
    pode ter visto a chave revogada ou as listas trocadas nesse intervalo. Toda
    rota de escrita chama isto como primeira coisa da transação e autoriza com o
    ``Caller`` devolvido. Chave revogada ou sumida dá o mesmo 403 da autenticação.
    """
    row = conn.execute(
        "SELECT name, policy, revoked_at FROM host_key WHERE id = ?",
        (caller.key_id,),
    ).fetchone()
    if row is None or row[2] is not None:
        raise forbidden()
    return _load_caller(conn, caller.key_id, row[0], bool(row[1]))


class Route(IntEnum):
    """Rotas do desenho, pelo número da tabela."""

    OPEN_RUN = 1
    CLOSE_RUN = 2
    BATCH_PLAN = 3
    BATCH = 4
    LEASE_ACQUIRE = 5
    LEASE_RENEW = 6
    LEASE_RELEASE = 7
    LEASE_LIST = 8
    PLAN_LOOKUP = 9
    PLAN_ACROSS = 10
    SOURCE_PLAN = 11
    CURRENT_MANY = 12
    CURRENT_ONE = 13
    LATEST_VERSION = 14
    ORPHANS = 15
    EXCLUSIONS_LIST = 16
    EXCLUSION_SHA_PUT = 17
    EXCLUSION_SHA_DELETE = 18
    EXCLUSION_PATH_PUT = 19
    EXCLUSION_PATH_DELETE = 20
    EXCEPTIONS_LIST = 21
    EXCEPTION_PUT = 22
    EXCEPTION_DELETE = 23
    EXCEPTIONS_IMPORT = 24
    RUN_GET = 25


#: Rotas de política que exigem ``policy`` na chave. As leituras (16 e 21) são
#: abertas a qualquer chave válida.
POLICY_ROUTES = frozenset(
    {
        Route.EXCLUSION_SHA_PUT,
        Route.EXCLUSION_SHA_DELETE,
        Route.EXCLUSION_PATH_PUT,
        Route.EXCLUSION_PATH_DELETE,
        Route.EXCEPTION_PUT,
        Route.EXCEPTION_DELETE,
        Route.EXCEPTIONS_IMPORT,
    }
)
LEASE_ROUTES = frozenset({Route.LEASE_ACQUIRE, Route.LEASE_RENEW, Route.LEASE_RELEASE})
_COLLECT_LEASES = ("ingest:stream:", "ingest:finalize:")
_CONVERT_LEASE = "lake:build:"


@dataclass(frozen=True)
class RequestFacts:
    """O que a rota já leu do pedido e do banco e a matriz precisa saber.

    ``sources``: ``source_id`` de cada item do lote. ``lease_name``: nome da
    concessão. ``run_key_id``: chave que abriu a execução do ``PATCH`` (``None`` se
    é provisória ou sem dono). ``cited_run_key_ids``: dono de cada ``run_uid``
    citado no lote que já existe (``None`` quando provisório).
    """

    sources: Iterable[str] = ()
    lease_name: str | None = None
    run_key_id: str | None = None
    cited_run_key_ids: Iterable[str | None] = field(default_factory=tuple)


def authorize(caller: Caller, route: Route, facts: RequestFacts | None = None) -> None:
    """Levanta ``LedgerProblem`` (403 ou 409) se a chave não pode usar a rota."""
    facts = facts or RequestFacts()
    if route in POLICY_ROUTES and not caller.policy:
        raise forbidden("Esta chave não tem permissão para alterar a política.")
    if route is Route.CLOSE_RUN:
        _require_run_owner(caller, facts.run_key_id)
    elif route is Route.BATCH:
        _authorize_batch(caller, facts)
    elif route in LEASE_ROUTES:
        _authorize_lease(caller, facts.lease_name or "")


def _require_run_owner(caller: Caller, owner: str | None) -> None:
    if owner is not None and owner != caller.key_id:
        raise conflict("A execução foi aberta por outra chave.")


def _authorize_batch(caller: Caller, facts: RequestFacts) -> None:
    refused = sorted({s for s in facts.sources if s not in caller.collect})
    if refused:
        raise forbidden(
            "Fontes fora da lista de coleta desta chave: " + ", ".join(refused) + ".",
            sources=refused,
        )
    for owner in facts.cited_run_key_ids:
        _require_run_owner(caller, owner)


def _authorize_lease(caller: Caller, name: str) -> None:
    """Regra dos nomes de concessão (desenho, seção 5.3)."""
    for prefix in _COLLECT_LEASES:
        if name.startswith(prefix):
            segment = name[len(prefix) :]
            if segment == "all":
                if not caller.collect:
                    raise forbidden(
                        "A concessão 'all' exige uma lista de coleta não vazia."
                    )
            elif segment not in caller.collect:
                raise forbidden(
                    f"A fonte '{segment}' não está na lista de coleta desta chave."
                )
            return
    if name.startswith(_CONVERT_LEASE):
        source_id = name[len(_CONVERT_LEASE) :]
        if source_id not in caller.convert:
            raise forbidden(
                f"A fonte '{source_id}' não está na lista de conversão desta chave."
            )


def record_denial(
    conn: sqlite3.Connection,
    clock: Clock,
    caller: Caller,
    *,
    action: str,
    target_type: str,
    target_id: str,
    details: dict[str, object] | None = None,
    declared: str | None = None,
) -> None:
    """Grava em ``audit`` uma recusa (ex.: ``PATCH`` de outra chave).

    Deve rodar dentro de uma transação de escrita já aberta; a rota decide se o
    registro sobrevive à resposta de erro.
    """
    conn.execute(
        "INSERT INTO audit (at, key_id, actor, declared, action, target_type,"
        " target_id, details) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            to_db(clock.now()),
            caller.key_id,
            caller.name,
            declared,
            action,
            target_type,
            target_id,
            None if details is None else json.dumps(details, sort_keys=True),
        ),
    )
