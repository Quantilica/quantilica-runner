"""Concessões com prazo (rotas 5, 6, 7 e 8).

Uma concessão é um nome com um dono e um prazo. O dono é o par ``(key_id,
holder)``: o ``holder`` é o que o cliente declara e o ``key_id`` vem da chave
autenticada, nunca do corpo. Adquirir só tem êxito se o nome está livre, a
concessão anterior venceu ou o dono é o mesmo (readquirir renova). Renovar e soltar
exigem ser o dono. O relógio é lido dentro da transação.

Dois comportamentos do portal ficam fixados de propósito: soltar a concessão
vencida de outro dono devolve ``released: false``, e renovar uma concessão vencida
que ninguém tomou funciona. Mudar qualquer um exige mudar o portal e este servidor
juntos.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import timedelta
from typing import Any

from quantilica.core.ledger_contract import (
    LeaseAcquire,
    LeaseListQuery,
    LeaseNamePath,
    LeaseReleaseQuery,
    LeaseRenew,
)

from . import auth, db, entry
from .auth import Caller, RequestFacts, Route
from .clock import to_db
from .entry import Request, Response
from .errors import LedgerProblem

_COLUMNS = "name, holder, key_id, acquired_at, renewed_at, expires_at, details"


def _public(row: tuple[Any, ...]) -> dict[str, Any]:
    """A concessão no formato do fio; o ``key_id`` não sai."""
    name, holder, _key_id, acquired, renewed, expires, details = row
    return {
        "name": name,
        "holder": holder,
        "acquired_at": entry.wire_datetime(acquired),
        "renewed_at": entry.wire_datetime(renewed),
        "expires_at": entry.wire_datetime(expires),
        "details": None if details is None else json.loads(details),
    }


def _find(conn: sqlite3.Connection, name: str) -> tuple[Any, ...] | None:
    return conn.execute(
        f"SELECT {_COLUMNS} FROM lease WHERE name = ?", (name,)
    ).fetchone()


def _seconds(requested: int | None, request: Request) -> int:
    limits = request.limits
    ttl = (
        requested
        if requested is not None
        else min(limits.lease_default_s, limits.lease_max_s)
    )
    if ttl > limits.lease_max_s:
        raise entry.invalid(
            f"ttl_seconds={ttl} passa do prazo máximo de {limits.lease_max_s} s.",
            max_ttl_seconds=limits.lease_max_s,
        )
    return ttl


def _not_owner(name: str, current: tuple[Any, ...], holder: str) -> LedgerProblem:
    return auth.conflict(
        f"A concessão {name!r} está com {current[1]!r}, não com {holder!r}.",
        lease=_public(current),
    )


def _name_from_path(request: Request) -> str:
    name = entry.parse_params(LeaseNamePath, request.params, where="path").name
    return name


def _deferred_name(request: Request) -> tuple[str, entry.NulProblem | None]:
    """O nome do caminho e, à parte, o erro de NUL (para levantá-lo depois)."""
    try:
        return _name_from_path(request), None
    except entry.NulProblem as problem:
        return "", problem


def acquire(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``POST leases``: adquire ou renova; 409 se está com outro dono."""
    body = entry.parse_object(
        entry.read_body(request, "POST /ingest/leases"), LeaseAcquire
    )
    seconds = _seconds(body.ttl_seconds, request)
    details = (
        None if body.details is None else json.dumps(body.details, ensure_ascii=False)
    )
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.LEASE_ACQUIRE, RequestFacts(lease_name=body.name))
        now = request.clock.now()
        now_db = to_db(now)
        expires_db = to_db(now + timedelta(seconds=seconds))
        current = _find(conn, body.name)
        if current is None:
            conn.execute(
                f"INSERT INTO lease ({_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    body.name,
                    body.holder,
                    caller.key_id,
                    now_db,
                    now_db,
                    expires_db,
                    details,
                ),
            )
        else:
            same_owner = current[1] == body.holder and current[2] == caller.key_id
            expired = current[5] <= now_db
            if not (expired or same_owner):
                raise auth.conflict(
                    f"A concessão {body.name!r} está com {current[1]!r} até "
                    f"{entry.iso_offset(current[5])}.",
                    lease=_public(current),
                )
            acquired = current[3] if same_owner and not expired else now_db
            conn.execute(
                "UPDATE lease SET holder = ?, key_id = ?, acquired_at = ?,"
                " renewed_at = ?, expires_at = ?, details = ? WHERE name = ?",
                (
                    body.holder,
                    caller.key_id,
                    acquired,
                    now_db,
                    expires_db,
                    details,
                    body.name,
                ),
            )
        row = _find(conn, body.name)
        assert row is not None
    return Response(200, {"data": _public(row)})


def renew(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``PUT leases/{name}``: renova a concessão do dono (404 e 409)."""
    # Como no portal, o NUL do nome vem depois da validação do corpo.
    name, pending = _deferred_name(request)
    body = entry.parse_object(
        entry.read_body(request, "PUT /ingest/leases"), LeaseRenew
    )
    if pending is not None:
        raise pending
    seconds = _seconds(body.ttl_seconds, request)
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.LEASE_RENEW, RequestFacts(lease_name=name))
        now = request.clock.now()
        updated = conn.execute(
            "UPDATE lease SET renewed_at = ?, expires_at = ?"
            " WHERE name = ? AND holder = ? AND key_id = ? RETURNING " + _COLUMNS,
            (
                to_db(now),
                to_db(now + timedelta(seconds=seconds)),
                name,
                body.holder,
                caller.key_id,
            ),
        ).fetchone()
        if updated is None:
            current = _find(conn, name)
            if current is None:
                raise LedgerProblem(
                    404,
                    type="not-found",
                    title="Não encontrado",
                    detail=f"Não há concessão {name!r} (ela pode ter sido solta).",
                )
            raise _not_owner(name, current, body.holder)
    return Response(200, {"data": _public(updated)})


def release(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``DELETE leases/{name}?holder=``: solta; idempotente."""
    # Como no portal: a query é validada antes; o NUL do nome vem antes o do holder.
    name, pending = _deferred_name(request)
    try:
        holder = entry.parse_params(LeaseReleaseQuery, request.query).holder
    except entry.NulProblem:
        if pending is not None:
            raise pending from None
        raise
    if pending is not None:
        raise pending
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.LEASE_RELEASE, RequestFacts(lease_name=name))
        now_db = to_db(request.clock.now())
        removed = conn.execute(
            "DELETE FROM lease WHERE name = ? AND holder = ? AND key_id = ?"
            " RETURNING name",
            (name, holder, caller.key_id),
        ).fetchone()
        released = removed is not None
        if not released:
            current = _find(conn, name)
            # Inexistente ou vencida e de outro dono: já está livre, nada a soltar.
            if current is not None and current[5] > now_db:
                raise _not_owner(name, current, holder)
    return Response(200, {"released": released, "name": name})


def list_leases(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``GET leases?all=``: só as ativas, ou todas com ``all=true``."""
    query = entry.parse_params(LeaseListQuery, request.query)
    with db.read(conn):
        now_db = to_db(request.clock.now())
        if query.all_:
            rows = conn.execute(
                f"SELECT {_COLUMNS} FROM lease ORDER BY name"
            ).fetchall()
        else:
            rows = conn.execute(
                f"SELECT {_COLUMNS} FROM lease WHERE expires_at > ? ORDER BY name",
                (now_db,),
            ).fetchall()
    return Response(200, {"data": [_public(r) for r in rows]})
