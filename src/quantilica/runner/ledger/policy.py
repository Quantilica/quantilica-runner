"""Política do ledger: exclusões e exceções da auditoria do lago (rotas 16 a 24).

As leituras (``GET exclusions`` e ``GET exceptions``) são abertas a qualquer chave
válida. Toda escrita exige ``policy`` na chave, reconfere a chave como primeira
coisa dentro da transação, lê o relógio depois do ``BEGIN IMMEDIATE`` e grava uma
linha em ``audit`` na mesma transação (quem pediu, o que mudou). A política é
global: nenhuma escrita é restrita por fonte.

A lógica é a do portal. As datas de exclusões e de exceções saem sem fração de
segundo (``AAAA-MM-DDTHH:MM:SSZ``); só ``meta.generated_at`` mantém a fração.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import sqlite3
from dataclasses import dataclass
from typing import Any
from zoneinfo import ZoneInfo

from quantilica.core.ledger import normalize_path, normalize_sha256
from quantilica.core.ledger_contract import (
    ExceptionDeleteQuery,
    ExceptionImportIn,
    ExceptionIn,
    ExceptionsQuery,
    ExclusionPathDeleteQuery,
    ExclusionsQuery,
    PathExclusionIn,
    ShaExclusionIn,
)

from . import auth, db, entry
from .auth import Caller, Route
from .clock import from_db, to_db
from .entry import Request, Response
from .errors import LedgerProblem

#: Fuso em que uma data pura de expiração vale até o fim do dia.
_EXPIRATION_ZONE = ZoneInfo("America/Sao_Paulo")

_SHA_COLUMNS = "sha256, reason, note, use_previous, created_at"
_PATH_COLUMNS = "original_path, sha256, reason, note, created_at"
_EXCEPTION_COLUMNS = "path, source_id, motivo, criado_por, criado_em, expira_em"


# --- formato e erros -----------------------------------------------------------


def _iso(text: str | None) -> str | None:
    """Data do banco como o portal a escreve nestas rotas: segundos, com ``Z``."""
    if text is None:
        return None
    return from_db(text).strftime("%Y-%m-%dT%H:%M:%SZ")


def _not_found(detail: str) -> LedgerProblem:
    return LedgerProblem(404, type="not-found", title="Não encontrado", detail=detail)


def _sha(value: str) -> str:
    try:
        return normalize_sha256(value)
    except ValueError as exc:
        raise entry.invalid(str(exc)) from exc


def _normalizing_query[M](model: type[M], values: dict[str, str]) -> M:
    """Valida a query; o erro de normalização sai como 422 ``Dados inválidos``.

    No portal o tamanho e o tipo são do framework (``Erro de validação``), mas a
    normalização do caminho e do SHA-256 é da rota e responde com o texto do erro.
    """
    try:
        return entry.parse_params(model, values)
    except entry.NulProblem:
        raise
    except LedgerProblem as problem:
        errors = problem.extra.get("errors") or []
        if errors and all(e.get("type") == "value_error" for e in errors):
            message = str(errors[0]["msg"]).removeprefix("Value error, ")
            raise entry.invalid(message) from None
        raise


def _put_response(created: bool, data: dict[str, Any]) -> Response:
    return Response(201 if created else 200, {"data": data, "created": created})


# --- auditoria -----------------------------------------------------------------


def _audit(
    conn: sqlite3.Connection,
    now_db: str,
    caller: Caller,
    request: Request,
    action: str,
    target_type: str,
    target_id: str,
    details: dict[str, Any],
) -> None:
    conn.execute(
        "INSERT INTO audit (at, key_id, actor, declared, action, target_type,"
        " target_id, details) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            now_db,
            caller.key_id,
            caller.name,
            request.actor,
            action,
            target_type,
            target_id,
            json.dumps(details, ensure_ascii=False, sort_keys=True),
        ),
    )


# --- exclusões -----------------------------------------------------------------


def _sha_dict(row: tuple[Any, ...]) -> dict[str, Any]:
    sha, reason, note, use_previous, created_at = row
    return {
        "kind": "sha",
        "sha256": sha.strip(),
        "original_path": None,
        "reason": reason,
        "note": note,
        "use_previous": bool(use_previous),
        "created_at": _iso(created_at),
    }


def _path_dict(row: tuple[Any, ...]) -> dict[str, Any]:
    path, sha, reason, note, created_at = row
    return {
        "kind": "path",
        "sha256": sha.strip(),
        "original_path": path,
        "reason": reason,
        "note": note,
        "use_previous": False,
        "created_at": _iso(created_at),
    }


def _find_sha(conn: sqlite3.Connection, sha: str) -> tuple[Any, ...] | None:
    return conn.execute(
        f"SELECT {_SHA_COLUMNS} FROM file_exclusion WHERE sha256 = ?", (sha,)
    ).fetchone()


def _find_path(conn: sqlite3.Connection, path: str, sha: str) -> tuple[Any, ...] | None:
    return conn.execute(
        f"SELECT {_PATH_COLUMNS} FROM file_exclusion_path"
        " WHERE original_path = ? AND sha256 = ?",
        (path, sha),
    ).fetchone()


def list_exclusions(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``GET exclusions``: as duas tabelas, da mais antiga à mais nova."""
    query = entry.parse_params(ExclusionsQuery, request.query)
    rows: list[dict[str, Any]] = []
    with db.read(conn):
        if query.kind in (None, "sha"):
            rows += [
                _sha_dict(r)
                for r in conn.execute(f"SELECT {_SHA_COLUMNS} FROM file_exclusion")
            ]
        if query.kind in (None, "path"):
            rows += [
                _path_dict(r)
                for r in conn.execute(
                    f"SELECT {_PATH_COLUMNS} FROM file_exclusion_path"
                )
            ]
    rows.sort(
        key=lambda r: (r["created_at"] or "", r["sha256"], r["original_path"] or "")
    )
    page = rows[query.offset : query.offset + query.limit]
    return Response(
        200,
        {
            "data": page,
            "meta": {
                "count": len(page),
                "total": len(rows),
                "limit": query.limit,
                "offset": query.offset,
            },
        },
    )


def put_sha_exclusion(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``PUT exclusions/sha/{sha256}``: cria (201) ou atualiza (200)."""
    sha = _sha(request.params["sha256"])
    body = entry.parse_object(
        entry.read_body(request, "PUT /ingest/exclusions/sha"), ShaExclusionIn
    )
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.EXCLUSION_SHA_PUT)
        now_db = to_db(request.clock.now())
        current = _find_sha(conn, sha)
        before = None if current is None else _sha_dict(current)
        if current is None:
            conn.execute(
                f"INSERT INTO file_exclusion ({_SHA_COLUMNS}) VALUES (?, ?, ?, ?, ?)",
                (sha, body.reason, body.note, int(body.use_previous), now_db),
            )
        else:
            conn.execute(
                "UPDATE file_exclusion SET reason = ?, note = ?, use_previous = ?"
                " WHERE sha256 = ?",
                (body.reason, body.note, int(body.use_previous), sha),
            )
        row = _find_sha(conn, sha)
        assert row is not None
        _audit(
            conn,
            now_db,
            caller,
            request,
            "ingest_exclusao_gravada",
            "ingest_file_exclusion",
            sha,
            {
                "criada": current is None,
                "motivo": body.reason,
                "nota": body.note,
                "use_previous": body.use_previous,
                "antes": before,
            },
        )
    return _put_response(current is None, _sha_dict(row))


def delete_sha_exclusion(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``DELETE exclusions/sha/{sha256}``."""
    sha = _sha(request.params["sha256"])
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.EXCLUSION_SHA_DELETE)
        now_db = to_db(request.clock.now())
        current = _find_sha(conn, sha)
        if current is None:
            raise _not_found(f"Exclusão não encontrada: {sha}")
        conn.execute("DELETE FROM file_exclusion WHERE sha256 = ?", (sha,))
        _audit(
            conn,
            now_db,
            caller,
            request,
            "ingest_exclusao_removida",
            "ingest_file_exclusion",
            sha,
            {"antes": _sha_dict(current)},
        )
    return Response(200, {"deleted": True, "sha256": sha})


def put_path_exclusion(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``PUT exclusions/path``: o par caminho + SHA-256 precisa ter versão (422)."""
    body = entry.parse_object(
        entry.read_body(request, "PUT /ingest/exclusions/path"), PathExclusionIn
    )
    path, sha = body.original_path, body.sha256
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.EXCLUSION_PATH_PUT)
        now_db = to_db(request.clock.now())
        exists = conn.execute(
            "SELECT 1 FROM file_version WHERE original_path = ? AND sha256 = ? LIMIT 1",
            (path, sha),
        ).fetchone()
        if exists is None:
            raise entry.invalid(
                f"Nenhuma versão com o caminho {path} e o sha256 {sha} em "
                "ingest.file_version; confira o par (a exclusão por caminho exige "
                "os dois)."
            )
        current = _find_path(conn, path, sha)
        before = None if current is None else _path_dict(current)
        if current is None:
            conn.execute(
                f"INSERT INTO file_exclusion_path ({_PATH_COLUMNS})"
                " VALUES (?, ?, ?, ?, ?)",
                (path, sha, body.reason, body.note, now_db),
            )
        else:
            conn.execute(
                "UPDATE file_exclusion_path SET reason = ?, note = ?"
                " WHERE original_path = ? AND sha256 = ?",
                (body.reason, body.note, path, sha),
            )
        row = _find_path(conn, path, sha)
        assert row is not None
        _audit(
            conn,
            now_db,
            caller,
            request,
            "ingest_exclusao_gravada",
            "ingest_file_exclusion_path",
            f"{path}#{sha}",
            {
                "criada": current is None,
                "motivo": body.reason,
                "nota": body.note,
                "antes": before,
            },
        )
    return _put_response(current is None, _path_dict(row))


def delete_path_exclusion(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``DELETE exclusions/path?original_path=&sha256=``."""
    query = _normalizing_query(ExclusionPathDeleteQuery, dict(request.query))
    path, sha = query.original_path, query.sha256
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.EXCLUSION_PATH_DELETE)
        now_db = to_db(request.clock.now())
        current = _find_path(conn, path, sha)
        if current is None:
            raise _not_found(f"Exclusão não encontrada: {path} ({sha})")
        conn.execute(
            "DELETE FROM file_exclusion_path WHERE original_path = ? AND sha256 = ?",
            (path, sha),
        )
        _audit(
            conn,
            now_db,
            caller,
            request,
            "ingest_exclusao_removida",
            "ingest_file_exclusion_path",
            f"{path}#{sha}",
            {"antes": _path_dict(current)},
        )
    return Response(200, {"deleted": True, "original_path": path, "sha256": sha})


# --- exceções da auditoria do lago ---------------------------------------------


def parse_expiration(value: str | None) -> dt.datetime | None:
    """Data pura (``2026-12-31``) vale até 23:59:59 desse dia em São Paulo (UTC).

    Data e hora ISO valem como dadas (sem fuso, em UTC). ``ValueError`` se ilegível.
    """
    if value is None or not str(value).strip():
        return None
    text = str(value).strip()
    try:
        if "T" not in text and " " not in text:
            day = dt.date.fromisoformat(text)
            end = dt.datetime.combine(day, dt.time(23, 59, 59), tzinfo=_EXPIRATION_ZONE)
            return end.astimezone(dt.UTC)
        moment = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"data de expiração inválida: {value!r}") from exc
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=dt.UTC)
    return moment.astimezone(dt.UTC)


def _expiration_db(value: str | None) -> str | None:
    """A expiração pedida, já no formato do banco; 422 se ilegível."""
    try:
        moment = parse_expiration(value)
    except ValueError as exc:
        raise entry.invalid(str(exc)) from exc
    return None if moment is None else to_db(moment)


def default_source(path: str) -> str:
    """A fonte é a primeira pasta do caminho."""
    return normalize_path(path).split("/", 1)[0]


@dataclass(frozen=True, slots=True)
class ReadException:
    path: str
    reason: str


def read_exceptions_text(text: str, default_reason: str) -> list[ReadException]:
    """Lê o arquivo texto antigo: um caminho por linha, ``#`` comenta.

    Um comentário ``# ...`` acima de um bloco vira o motivo do bloco, até uma linha
    em branco ou outro comentário. Caminho fora de bloco comentado usa
    ``default_reason``; repetido fica com a primeira ocorrência.
    """
    items: dict[str, ReadException] = {}
    comment: list[str] = []
    reason = default_reason
    last_was_path = False
    for number, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line:
            comment, reason, last_was_path = [], default_reason, False
            continue
        if line.startswith("#"):
            if last_was_path:
                comment, last_was_path = [], False
            body = line.lstrip("#").strip()
            if body:
                comment.append(body)
            reason = " ".join(comment) or default_reason
            continue
        last_was_path = True
        try:
            path = normalize_path(line)
        except ValueError as exc:
            raise entry.invalid(f"linha {number}: {exc}") from exc
        items.setdefault(path, ReadException(path, reason))
    return list(items.values())


def _exception_dict(row: tuple[Any, ...], now_db: str) -> dict[str, Any]:
    path, source_id, reason, created_by, created_at, expires_at = row
    return {
        "path": path,
        "source_id": source_id,
        "motivo": reason,
        "criado_por": created_by,
        "criado_em": _iso(created_at),
        "expira_em": _iso(expires_at),
        "vigente": expires_at is None or expires_at > now_db,
    }


def exceptions_digest(items: list[dict[str, Any]]) -> str:
    """SHA-256 das linhas JSON canônicas das exceções (a ordem da lista).

    É a conta de ``lake_exceptions_sha256`` do retrato do ledger: quem a conferia
    confere igual pela API.
    """
    digest = hashlib.sha256()
    for item in items:
        record = {
            k: item[k]
            for k in (
                "path",
                "source_id",
                "motivo",
                "criado_por",
                "criado_em",
                "expira_em",
            )
        }
        line = json.dumps(
            record, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        digest.update(line.encode("utf-8") + b"\n")
    return digest.hexdigest()


def _find_exception(conn: sqlite3.Connection, path: str) -> tuple[Any, ...] | None:
    return conn.execute(
        f"SELECT {_EXCEPTION_COLUMNS} FROM lake_exception WHERE path = ?", (path,)
    ).fetchone()


def list_exceptions(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``GET exceptions``: por padrão só as vigentes; ``meta.sha256`` das vigentes."""
    query = entry.parse_params(ExceptionsQuery, request.query)
    with db.read(conn):
        now = request.clock.now()
        now_db = to_db(now)
        if query.source_id:
            rows = conn.execute(
                f"SELECT {_EXCEPTION_COLUMNS} FROM lake_exception"
                " WHERE source_id = ? ORDER BY path",
                (query.source_id,),
            ).fetchall()
        else:
            rows = conn.execute(
                f"SELECT {_EXCEPTION_COLUMNS} FROM lake_exception ORDER BY path"
            ).fetchall()
    items = [_exception_dict(r, now_db) for r in rows]
    if not query.include_expired:
        items = [i for i in items if i["vigente"]]
    active = [i for i in items if i["vigente"]]
    return Response(
        200,
        {
            "data": items,
            "meta": {
                "count": len(items),
                "active_count": len(active),
                "sha256": exceptions_digest(active),
                "generated_at": entry.wire_datetime(now_db),
            },
        },
    )


def put_exception(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``POST exceptions``: cria (201) ou atualiza (200) a exceção do caminho."""
    body = entry.parse_object(
        entry.read_body(request, "POST /ingest/exceptions"), ExceptionIn
    )
    expires = _expiration_db(body.expira_em)
    source = (body.source_id or "").strip() or default_source(body.path)
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.EXCEPTION_PUT)
        now_db = to_db(request.clock.now())
        current = _find_exception(conn, body.path)
        before = None if current is None else _exception_dict(current, now_db)
        if current is None:
            conn.execute(
                f"INSERT INTO lake_exception ({_EXCEPTION_COLUMNS})"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (
                    body.path,
                    source,
                    body.motivo,
                    body.criado_por or caller.name,
                    now_db,
                    expires,
                ),
            )
        else:
            conn.execute(
                "UPDATE lake_exception SET source_id = ?, motivo = ?, expira_em = ?,"
                " criado_por = COALESCE(?, criado_por) WHERE path = ?",
                (source, body.motivo, expires, body.criado_por or None, body.path),
            )
        row = _find_exception(conn, body.path)
        assert row is not None
        _audit(
            conn,
            now_db,
            caller,
            request,
            "ingest_excecao_gravada",
            "ingest_lake_exception",
            body.path,
            {
                "criada": current is None,
                "motivo": body.motivo,
                "source_id": source,
                "expira_em": _iso(expires),
                "antes": before,
            },
        )
    return _put_response(current is None, _exception_dict(row, now_db))


def delete_exception(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``DELETE exceptions?path=``."""
    query = _normalizing_query(ExceptionDeleteQuery, dict(request.query))
    path = query.path
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.EXCEPTION_DELETE)
        now_db = to_db(request.clock.now())
        current = _find_exception(conn, path)
        if current is None:
            raise _not_found(f"Exceção não encontrada: {path}")
        conn.execute("DELETE FROM lake_exception WHERE path = ?", (path,))
        _audit(
            conn,
            now_db,
            caller,
            request,
            "ingest_excecao_removida",
            "ingest_lake_exception",
            path,
            {"antes": _exception_dict(current, now_db)},
        )
    return Response(200, {"deleted": True, "path": path})


def import_exceptions(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``POST exceptions/import``: idempotente, o que já existe fica como está."""
    body = entry.parse_object(
        entry.read_body(request, "POST /ingest/exceptions/import"), ExceptionImportIn
    )
    expires = _expiration_db(body.expira_em)
    reason = body.motivo.strip()
    entries = read_exceptions_text(body.text, reason)
    forced_source = (body.source_id or "").strip()
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        auth.authorize(caller, Route.EXCEPTIONS_IMPORT)
        now_db = to_db(request.clock.now())
        existing = {r[0] for r in conn.execute("SELECT path FROM lake_exception")}
        new = [e for e in entries if e.path not in existing]
        for e in new:
            conn.execute(
                f"INSERT INTO lake_exception ({_EXCEPTION_COLUMNS})"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (
                    e.path,
                    forced_source or default_source(e.path),
                    e.reason,
                    body.criado_por or caller.name,
                    now_db,
                    expires,
                ),
            )
        result = {"added": len(new), "existing": len(entries) - len(new)}
        _audit(
            conn,
            now_db,
            caller,
            request,
            "ingest_excecoes_importadas",
            "ingest_lake_exception",
            "importacao",
            {**result, "motivo": reason, "caminhos": [e.path for e in new][:200]},
        )
    return Response(200, result)
