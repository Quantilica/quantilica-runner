"""Execuções: abrir, fechar e ler (rotas 1, 2 e 25).

Cada execução tem um ``run_uid`` escolhido pelo cliente. Abrir é idempotente. Uma
execução provisória (criada por um lote que chegou antes, marcada com
``details.auto``) é preenchida pela abertura de verdade. O relógio é lido dentro da
transação, depois do ``BEGIN IMMEDIATE``: lido antes, a espera pela trava
encurtaria os prazos gravados.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from quantilica.core.ledger_contract import RunClose, RunIn, RunPath

from . import auth, db, entry
from .auth import Caller, RequestFacts, Route
from .clock import from_db, to_db
from .entry import Request, Response
from .errors import LedgerProblem

_COLUMNS = (
    "id, run_uid, fetcher, command, slug, started_at, finished_at, status,"
    " exit_code, hostname, git_sha, log_path, duration_s, details, received_at,"
    " key_id"
)


def _dumps(value: dict[str, Any] | None) -> str | None:
    return None if value is None else json.dumps(value, ensure_ascii=False)


def run_dict(row: sqlite3.Row | tuple[Any, ...]) -> dict[str, Any]:
    """A execução no formato do fio (sem o ``key_id``, que não faz parte dele)."""
    (
        run_id,
        run_uid,
        fetcher,
        command,
        slug,
        started_at,
        finished_at,
        status,
        exit_code,
        hostname,
        git_sha,
        log_path,
        duration_s,
        details,
        received_at,
        _key_id,
    ) = row
    return {
        "id": run_id,
        "run_uid": run_uid,
        "fetcher": fetcher,
        "command": command,
        "slug": slug,
        "started_at": entry.wire_datetime(started_at),
        "finished_at": entry.wire_datetime(finished_at),
        "status": status,
        "exit_code": exit_code,
        "hostname": hostname,
        "git_sha": git_sha,
        "log_path": log_path,
        "duration_s": duration_s,
        "details": None if details is None else json.loads(details),
        "received_at": entry.wire_datetime(received_at),
    }


def _find(conn: sqlite3.Connection, run_uid: str) -> tuple[Any, ...] | None:
    return conn.execute(
        f"SELECT {_COLUMNS} FROM fetch_run WHERE run_uid = ?", (run_uid,)
    ).fetchone()


def _not_found(run_uid: str) -> LedgerProblem:
    return LedgerProblem(
        404,
        type="not-found",
        title="Não encontrado",
        detail=f"Execução {run_uid} não existe.",
    )


def _is_provisional(row: tuple[Any, ...]) -> bool:
    details = row[13]
    return details is not None and json.loads(details).get("auto") is True


def open_run(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``POST runs``: abre (201) ou devolve a existente (200)."""
    body = entry.parse_object(entry.read_body(request, "POST /ingest/runs"), RunIn)
    run_uid = str(body.run_uid)
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        now = request.clock.now()
        started = body.started_at or now
        started_db = to_db(started)
        created = (
            conn.execute(
                "INSERT INTO fetch_run (run_uid, fetcher, command, slug, started_at,"
                " status, hostname, git_sha, log_path, details, received_at, key_id)"
                " VALUES (?, ?, ?, ?, ?, 'running', ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(run_uid) DO NOTHING RETURNING id",
                (
                    run_uid,
                    body.fetcher,
                    body.command,
                    body.slug,
                    started_db,
                    body.hostname,
                    body.git_sha,
                    body.log_path,
                    _dumps(body.details),
                    to_db(now),
                    caller.key_id,
                ),
            ).fetchone()
            is not None
        )
        row = _find(conn, run_uid)
        assert row is not None
        if not created and _is_provisional(row):
            owner = row[15]
            if owner is not None and owner != caller.key_id:
                raise auth.conflict("A execução foi aberta por outra chave.")
            conn.execute(
                "UPDATE fetch_run SET fetcher = ?, command = ?, slug = ?,"
                " started_at = ?, hostname = ?, git_sha = ?, log_path = ?,"
                " details = ?, key_id = ? WHERE run_uid = ?",
                (
                    body.fetcher,
                    body.command,
                    body.slug,
                    min(started_db, row[5]),
                    body.hostname,
                    body.git_sha,
                    body.log_path,
                    _dumps(body.details),
                    caller.key_id,
                    run_uid,
                ),
            )
            row = _find(conn, run_uid)
            assert row is not None
    return Response(
        201 if created else 200,
        {"data": run_dict(row), "created": created},
    )


def close_run(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``PATCH runs/{run_uid}``: fecha a execução; repetir é seguro."""
    run_uid = str(entry.parse_params(RunPath, request.params, where="path").run_uid)
    body = entry.parse_object(entry.read_body(request, "PATCH /ingest/runs"), RunClose)
    denied: LedgerProblem | None = None
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        now = request.clock.now()
        row = _find(conn, run_uid)
        if row is None:
            raise _not_found(run_uid)
        try:
            auth.authorize(caller, Route.CLOSE_RUN, RequestFacts(run_key_id=row[15]))
        except LedgerProblem as problem:
            # O registro da recusa tem de sobreviver à resposta de erro.
            auth.record_denial(
                conn,
                request.clock,
                caller,
                action="run.close.denied",
                target_type="run",
                target_id=run_uid,
                declared=request.actor,
            )
            denied = problem
        else:
            finished = body.finished_at or now
            duration = body.duration_s
            if duration is None:
                started = from_db(row[5])
                duration = max(int((finished - started).total_seconds()), 0)
            details = row[13] and json.loads(row[13])
            if body.details:
                details = {**(details or {}), **body.details}
            conn.execute(
                "UPDATE fetch_run SET status = ?, finished_at = ?,"
                " exit_code = COALESCE(?, exit_code), duration_s = ?, details = ?,"
                " key_id = COALESCE(key_id, ?) WHERE run_uid = ?",
                (
                    body.status,
                    to_db(finished),
                    body.exit_code,
                    duration,
                    _dumps(details),
                    caller.key_id,
                    run_uid,
                ),
            )
            row = _find(conn, run_uid)
            assert row is not None
    if denied is not None:
        raise denied
    return Response(200, {"data": run_dict(row)})


def get_run(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``GET runs/{run_uid}``."""
    run_uid = str(entry.parse_params(RunPath, request.params, where="path").run_uid)
    with db.read(conn):
        row = _find(conn, run_uid)
    if row is None:
        raise _not_found(run_uid)
    return Response(200, {"data": run_dict(row)})
