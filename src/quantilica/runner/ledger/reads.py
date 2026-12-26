"""Leituras do ledger (rotas 9 a 15): consulta, plano, vigentes, última versão, órfãos.

Só leem. A conta da vigente e do plano é de ``plan.resolve`` (cache persistente
preso a um token); aqui ficam a montagem das respostas, a paginação, o ``ETag``
com o 304 e o 412, a validação do objeto no depósito (``with=gdrive``) e as
consultas de ``lookup``, ``versions/latest`` e ``orphans``.

Toda leitura vale para qualquer chave válida (sem papel, sem lista de fontes). As
datas saem por ``entry.wire_datetime``. ``plan.resolve`` precisa de uma conexão
fora de transação: as rotas o chamam antes de abrir ``db.read`` para o resto.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from bisect import bisect_right
from collections.abc import Iterable, Sequence
from typing import Any

from quantilica.core.ledger_contract import (
    CurrentManyQuery,
    LatestVersionQuery,
    LookupIn,
    OrphansQuery,
    PlanAcrossQuery,
    SourceCurrentQuery,
    SourcePath,
    is_versioned,
)

from . import db, entry, plan
from .auth import Caller
from .batch_plan import ultimo_escrito_por_caminho
from .entry import Request, Response
from .errors import LedgerProblem
from .plan import VersionRow, _plan_changed

GDRIVE_NOT_VERIFIED = "not-verified"
GDRIVE_REUSED = "reused"


def _json(values: Iterable[Any]) -> str:
    return json.dumps(list(values), ensure_ascii=False)


def _manifest(text: str | None) -> Any:
    return None if text is None else json.loads(text)


def _now_text(request: Request) -> str:
    """``generated_at`` como o portal: segundos, UTC, com ``Z``."""
    return request.clock.now().strftime("%Y-%m-%dT%H:%M:%SZ")


def etag_matches(etag: str, if_none_match: str | None) -> bool:
    """``If-None-Match`` casa com ``etag`` (comparações fracas ``W/`` e listas)."""
    if not if_none_match:
        return False
    wanted = etag.strip().removeprefix("W/")
    return wanted in (c.strip().removeprefix("W/") for c in if_none_match.split(","))


# --------------------------------------------------------------------------------------
# Parâmetros
# --------------------------------------------------------------------------------------

_EMPTY = "sources vazio"


def _query[M](model: type[M], request: Request) -> M:
    """Valida a query; ``sources`` só com separadores é o 422 de dados do portal.

    No portal esse erro sai da rota, depois da validação do framework, com o
    formato de erro de dados e não o de parâmetros: só vale quando não há outro
    erro de query.
    """
    try:
        return entry.parse_params(model, request.query)
    except LedgerProblem as problem:
        errors = problem.extra.get("errors")
        if problem.status != 422 or not isinstance(errors, list):
            raise
        kept = [e for e in errors if not str(e.get("msg", "")).endswith(_EMPTY)]
        if len(kept) == len(errors):
            raise
        if not kept:
            raise entry.invalid(_EMPTY) from None
        raise entry.invalid(
            entry.QUERY_DETAIL, title="Erro de validação", errors=kept
        ) from None


def _source_of_path(request: Request) -> tuple[str, entry.NulProblem | None]:
    """O ``source_id`` do caminho e, à parte, o erro de NUL (levantado depois)."""
    try:
        return (
            entry.parse_params(SourcePath, request.params, where="path").source_id,
            None,
        )
    except entry.NulProblem as problem:
        return "", problem


def _page_size(requested: int | None, request: Request) -> int:
    maximum = request.limits.lookup_max_items
    return min(requested or maximum, maximum)


# --------------------------------------------------------------------------------------
# Rota 9: lookup
# --------------------------------------------------------------------------------------


def consultar_plano(
    conn: sqlite3.Connection,
    caminhos: Sequence[str],
    urls: Sequence[str],
    fonte: str | None,
    *,
    com_manifesto: bool,
) -> dict[str, Any]:
    """Versões verificadas por caminho (da mais nova à mais antiga) e por URL.

    Caminho: ``etag``, ``last_modified``, ``size_bytes``, datas, ``sha256`` e
    ``last_seen_at`` do artefato. URL: só tamanho e datas. Caminho ou URL sem versão
    verificada não aparece.
    """
    por_caminho: dict[str, list[dict[str, Any]]] = {}
    unicos = list(dict.fromkeys(caminhos))
    if unicos:
        manifesto = ", fv.manifest" if com_manifesto else ""
        rows = conn.execute(
            "SELECT fv.original_path, fv.id, fv.sha256, fv.etag, fv.last_modified,"
            " fv.size_bytes, fv.created_at, fv.observed_at, a.last_seen_at"
            f"{manifesto}"
            " FROM file_version fv LEFT JOIN artifact a ON a.sha256 = fv.sha256"
            " WHERE fv.verified = 1"
            " AND fv.original_path IN (SELECT value FROM json_each(?))"
            " ORDER BY fv.original_path, fv.observed_at DESC, fv.id DESC",
            (_json(unicos),),
        ).fetchall()
        for row in rows:
            item = {
                "version_id": row[1],
                "sha256": row[2].strip(),
                "etag": row[3],
                "last_modified": entry.wire_datetime(row[4]),
                "size_bytes": row[5],
                "created_at": entry.wire_datetime(row[6]),
                "observed_at": entry.wire_datetime(row[7]),
                "last_seen_at": entry.wire_datetime(row[8]),
            }
            if com_manifesto:
                item["manifest"] = _manifest(row[9])
            por_caminho.setdefault(row[0], []).append(item)

    por_url: dict[str, list[dict[str, Any]]] = {}
    unicas = list(dict.fromkeys(urls))
    if unicas and fonte:
        rows = conn.execute(
            "SELECT fv.url, fv.size_bytes, fv.created_at, fv.observed_at,"
            " a.last_seen_at"
            " FROM file_version fv LEFT JOIN artifact a ON a.sha256 = fv.sha256"
            " WHERE fv.verified = 1 AND fv.source_id = ?"
            " AND fv.url IN (SELECT value FROM json_each(?))"
            " ORDER BY fv.id",
            (fonte, _json(unicas)),
        ).fetchall()
        for url, size, created, observed, seen in rows:
            por_url.setdefault(url, []).append(
                {
                    "size_bytes": size,
                    "created_at": entry.wire_datetime(created),
                    "observed_at": entry.wire_datetime(observed),
                    "last_seen_at": entry.wire_datetime(seen),
                }
            )
    return {"paths": por_caminho, "urls": por_url}


def lookup(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``POST plan/lookup``: versões verificadas por caminho e por URL, em lote."""
    maximum = request.limits.lookup_max_items
    raw = entry.read_body(request, "POST /ingest/plan/lookup")
    body = entry.parse_object(raw, LookupIn)
    for name, items in (("paths", body.paths), ("urls", body.urls)):
        if len(items) > maximum:
            raise entry.batch_too_large(name, maximum, len(items))
    with db.read(conn):
        found = consultar_plano(
            conn, body.paths, body.urls, body.source_id, com_manifesto=body.manifest
        )
    return Response(200, found)


# --------------------------------------------------------------------------------------
# Rotas 10 e 11: plano
# --------------------------------------------------------------------------------------


def _resolve(
    conn: sqlite3.Connection,
    request: Request,
    sources: Sequence[str] | None,
    *,
    across: bool,
) -> plan.Resolved:
    return plan.resolve(
        conn,
        sources,
        across=across,
        clock=request.clock,
        cache_busy_timeout_ms=request.cache_busy_timeout_ms,
    )


def plan_across(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``GET plan?sources=``: o plano com a escolha entre as fontes."""
    query = _query(PlanAcrossQuery, request)
    resolved = _resolve(conn, request, query.source_names, across=True)
    return Response(
        200, {"generated_at": _now_text(request), "sources": resolved.plans}
    )


def source_plan(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``GET sources/{id}/plan``: assinatura e contagens da fonte."""
    source, pending = _source_of_path(request)
    if pending is not None:
        raise pending
    resolved = _resolve(conn, request, [source], across=False)
    return Response(
        200,
        {
            "source_id": source,
            "generated_at": _now_text(request),
            **resolved.plans[source],
        },
    )


# --------------------------------------------------------------------------------------
# Objeto no depósito e manifestos
# --------------------------------------------------------------------------------------


def validar_gdrive(
    conn: sqlite3.Connection, versoes: Sequence[VersionRow]
) -> dict[int, tuple[str | None, str | None]]:
    """``{id da versão: (gdrive_path válido, problema)}`` das vigentes dadas.

    O ``gdrive_path`` é o da PRÓPRIA versão. Vale se a versão é verificada e o
    caminho é de ``_versoes/`` (imutável) ou a última versão ESCRITA naquele caminho
    físico tem o mesmo SHA-256. Se outra escreveu por cima, o caminho é descartado
    com o problema ``reused``. Versão não verificada, ou sem caminho, volta
    ``not-verified``.
    """
    ids = [v.version_id for v in versoes]
    if not ids:
        return {}
    # lido na hora: o plano em cache não guarda o caminho nem a verificação
    current = {
        vid: (bool(verified), gp)
        for vid, verified, gp in conn.execute(
            "SELECT id, verified, gdrive_path FROM file_version"
            " WHERE id IN (SELECT value FROM json_each(?))",
            (_json(ids),),
        )
    }
    physical = list(
        dict.fromkeys(
            gp
            for verified, gp in current.values()
            if verified and gp and not is_versioned(gp)
        )
    )
    written = ultimo_escrito_por_caminho(conn, physical)
    out: dict[int, tuple[str | None, str | None]] = {}
    for v in versoes:
        verified, gp = current.get(v.version_id, (False, None))
        if not verified or not gp:
            out[v.version_id] = (None, GDRIVE_NOT_VERIFIED)
        elif is_versioned(gp) or written.get(gp) == v.sha256:
            out[v.version_id] = (gp, None)
        else:
            out[v.version_id] = (None, GDRIVE_REUSED)
    return out


def manifestos_das_versoes(
    conn: sqlite3.Connection, ids: Sequence[int]
) -> dict[int, Any]:
    """Manifesto de cada versão pelo ``id`` (a linha exata da vigente)."""
    if not ids:
        return {}
    rows = conn.execute(
        "SELECT id, manifest FROM file_version"
        " WHERE id IN (SELECT value FROM json_each(?))",
        (_json(ids),),
    ).fetchall()
    return {vid: _manifest(text) for vid, text in rows}


def _drive_digest(
    versoes: Sequence[VersionRow],
    validated: dict[int, tuple[str | None, str | None]],
) -> str:
    """Resumo do estado no depósito de TODAS as versões da lista."""
    digest = hashlib.sha256()
    for v in versoes:
        gdrive, problem = validated.get(v.version_id, (None, None))
        digest.update(f"{v.version_id}:{gdrive or ''}:{problem or ''}\n".encode())
    return digest.hexdigest()[:24]


# --------------------------------------------------------------------------------------
# Rotas 12 e 13: vigentes
# --------------------------------------------------------------------------------------


def _respond_current(
    conn: sqlite3.Connection,
    request: Request,
    resolved: plan.Resolved,
    header: dict[str, Any],
    query: SourceCurrentQuery | CurrentManyQuery,
) -> Response:
    """Monta a página das vigentes (uma fonte ou várias), com ETag, 304 e 412."""
    signature = resolved.signature
    etag = f'"{signature}"'
    if query.signature is not None and query.signature != signature:
        raise _plan_changed(query.signature, signature)
    view = query.view
    size = _page_size(query.limit, request)
    after = query.after
    with_drive = query.with_ == "gdrive"

    validated: dict[int, tuple[str | None, str | None]] | None = None
    drive_token: str | None = None
    whole: list[VersionRow] = []
    if with_drive:
        # ETag que cobre também o estado no depósito de TODA a lista
        whole = resolved.page(view=view).items
        with db.read(conn):
            validated = validar_gdrive(conn, whole)
        drive_token = _drive_digest(whole, validated)
        etag = f'"{signature}.{drive_token}"'
    if etag_matches(etag, request.header("If-None-Match")):
        return Response(304, None, {"ETag": etag})

    if with_drive:
        start = 0 if after is None else bisect_right([v.path for v in whole], after)
        items = whole[start : start + size]
        total = len(whole)
        next_after = items[-1].path if start + size < total and items else None
    else:
        page = resolved.page(after, size, view)
        items, total, next_after = page.items, page.total, page.next_after

    with db.read(conn):
        if validated is None:
            validated = validar_gdrive(conn, items)
        manifests = (
            manifestos_das_versoes(conn, [v.version_id for v in items])
            if query.manifest
            else {}
        )
    data = []
    for v in items:
        gdrive, problem = validated.get(v.version_id, (None, None))
        item: dict[str, Any] = {
            "path": v.path,
            "sha256": v.sha256,
            "source_id": v.source_id,
            "size_bytes": v.size_bytes,
            "url": v.url,
            "dataset_id": v.dataset_id,
            "version_id": v.version_id,
            "observed_at": entry.wire_datetime(v.observed_at),
            "gdrive_path": gdrive,
            "gdrive_issue": problem,
        }
        if query.manifest:
            item["manifest"] = manifests.get(v.version_id)
        data.append(item)
    meta: dict[str, Any] = {
        "view": view,
        "count": len(data),
        "total": total,
        "limit": size,
        "after": after,
        "next_after": next_after,
    }
    if drive_token is not None:
        meta["with"] = "gdrive"
        meta["drive_token"] = drive_token
    return Response(
        200,
        {**header, "generated_at": _now_text(request), "data": data, "meta": meta},
        {"ETag": etag},
    )


def current_one(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``GET sources/{id}/current``: vigentes da fonte, paginadas por caminho."""
    source, pending = _source_of_path(request)
    try:
        query = _query(SourceCurrentQuery, request)
    except entry.NulProblem:
        if pending is not None:
            raise pending from None
        raise
    if pending is not None:
        raise pending
    known = plan.known_signature(conn, source)
    if (
        known is not None
        and query.signature is None
        and query.with_ is None
        and etag_matches(f'"{known}"', request.header("If-None-Match"))
    ):
        return Response(304, None, {"ETag": f'"{known}"'})
    resolved = _resolve(conn, request, [source], across=False)
    header = {"source_id": source, **resolved.plans[source]}
    return _respond_current(conn, request, resolved, header, query)


def current_many(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``GET current?sources=``: a escolha sobre o histórico das fontes juntas."""
    query = _query(CurrentManyQuery, request)
    names = query.source_names
    resolved = _resolve(conn, request, names, across=True)
    header = {
        "sources": list(dict.fromkeys(names)),
        "signature": resolved.signature,
        "plans": resolved.plans,
    }
    return _respond_current(conn, request, resolved, header, query)


# --------------------------------------------------------------------------------------
# Rota 14: última versão do dataset
# --------------------------------------------------------------------------------------


def ultima_do_dataset(
    conn: sqlite3.Connection, fonte: str, dataset: str, *, so_verificadas: bool
) -> dict[str, Any] | None:
    """A versão mais nova (hora do evento, depois ``id``) com manifesto."""
    verified = "AND verified = 1 " if so_verificadas else ""
    row = conn.execute(
        "SELECT id, original_path, sha256, size_bytes, url, etag, last_modified,"
        " observed_at, created_at, verified, gdrive_path, manifest"
        " FROM file_version"
        " WHERE source_id = ? AND dataset_id = ?"
        f" AND manifest IS NOT NULL {verified}"
        "ORDER BY observed_at DESC, id DESC LIMIT 1",
        (fonte, dataset),
    ).fetchone()
    if row is None:
        return None
    return {
        "version_id": row[0],
        "source_id": fonte,
        "dataset_id": dataset,
        "original_path": row[1],
        "sha256": row[2].strip(),
        "size_bytes": row[3],
        "url": row[4],
        "etag": row[5],
        "last_modified": entry.wire_datetime(row[6]),
        "observed_at": entry.wire_datetime(row[7]),
        "created_at": entry.wire_datetime(row[8]),
        "verified": bool(row[9]),
        "gdrive_path": row[10],
        "manifest": _manifest(row[11]),
    }


def latest_version(
    conn: sqlite3.Connection, caller: Caller, request: Request
) -> Response:
    """``GET versions/latest``: a versão mais nova de ``(fonte, dataset)``."""
    query = entry.parse_params(LatestVersionQuery, request.query)
    with db.read(conn):
        found = ultima_do_dataset(
            conn,
            query.source_id,
            query.dataset_id,
            so_verificadas=query.verified_only,
        )
    if found is None:
        raise LedgerProblem(
            404,
            type="not-found",
            title="Não encontrado",
            detail=(
                f"Sem versão com manifesto para {query.source_id}/{query.dataset_id}."
            ),
        )
    return Response(200, {"data": found})


# --------------------------------------------------------------------------------------
# Rota 15: órfãos
# --------------------------------------------------------------------------------------


def orfaos(
    conn: sqlite3.Connection,
    *,
    fonte: str | None,
    depois_de: str | None,
    limite: int,
    com_manifesto: bool,
) -> dict[str, Any]:
    """Versões verificadas agrupadas por caminho, paginadas pelo caminho.

    Cada grupo traz todas as versões verificadas do caminho, da mais nova à mais
    antiga, porque o arquivo local pode bater com qualquer uma. A página tem até
    ``limite`` caminhos; ``next_after`` é o último deles (``null`` no fim).
    """
    filters = ["verified = 1"]
    params: list[Any] = []
    if fonte:
        filters.append("source_id = ?")
        params.append(fonte)
    if depois_de is not None:
        filters.append("original_path > ?")
        params.append(depois_de)
    params.append(limite + 1)
    paths = [
        r[0]
        for r in conn.execute(
            "SELECT DISTINCT original_path FROM file_version"
            f" WHERE {' AND '.join(filters)} ORDER BY original_path LIMIT ?",
            params,
        )
    ]
    has_more = len(paths) > limite
    paths = paths[:limite]
    groups: list[dict[str, Any]] = []
    if paths:
        manifest = ", manifest" if com_manifesto else ""
        extra = " AND source_id = ?" if fonte else ""
        rows = conn.execute(
            "SELECT original_path, id, sha256, size_bytes, source_id, dataset_id,"
            f" url, etag, last_modified, observed_at, gdrive_path{manifest}"
            " FROM file_version WHERE verified = 1"
            " AND original_path IN (SELECT value FROM json_each(?))"
            f"{extra} ORDER BY original_path, observed_at DESC, id DESC",
            (_json(paths), *([fonte] if fonte else [])),
        ).fetchall()
        index: dict[str, dict[str, Any]] = {}
        for row in rows:
            group = index.get(row[0])
            if group is None:
                group = index[row[0]] = {"original_path": row[0], "versions": []}
                groups.append(group)
            version = {
                "version_id": row[1],
                "sha256": row[2].strip(),
                "size_bytes": row[3],
                "source_id": row[4],
                "dataset_id": row[5],
                "url": row[6],
                "etag": row[7],
                "last_modified": entry.wire_datetime(row[8]),
                "observed_at": entry.wire_datetime(row[9]),
                "gdrive_path": row[10],
            }
            if com_manifesto:
                version["manifest"] = _manifest(row[11])
            group["versions"].append(version)
    return {
        "data": groups,
        "meta": {
            "limit": limite,
            "after": depois_de,
            "count": len(groups),
            "next_after": paths[-1] if has_more and paths else None,
        },
    }


def orphans(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``GET orphans``: versões verificadas por caminho, para o ``cleanup-orphans``."""
    query = entry.parse_params(OrphansQuery, request.query)
    with db.read(conn):
        found = orfaos(
            conn,
            fonte=query.source_id,
            depois_de=query.after,
            limite=_page_size(query.limit, request),
            com_manifesto=query.manifest,
        )
    return Response(200, found)
