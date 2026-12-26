"""Plano do lote (rota 3) e consultas de apoio ao lote.

``plan_batch`` decide, sem gravar, o que fazer com cada par ``(original_path,
sha256)`` antes do upload: ``skip`` (já existe versão verificada igual), ``alias``
(o conteúdo já está em outro caminho do depósito) ou ``upload`` (com o destino, que é
o caminho imutável quando o original está ocupado). O servidor não vê o depósito: o
cliente sobe o objeto e manda o lote depois.

As consultas são uma por pergunta, nunca uma por item. As listas vão ao SQLite como
um JSON lido por ``json_each``. ``_resolver_execucoes`` e ``_reentregas`` são usadas
pela gravação do lote.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from quantilica.core.ledger_contract import (
    PlanItem,
    is_versioned,
    versioned_path,
)

from . import db, entry
from .auth import Caller
from .clock import to_db
from .entry import Request, Response


def _json(values: Iterable[Any]) -> str:
    return json.dumps(list(values), ensure_ascii=False)


# --------------------------------------------------------------------------------------
# Consultas do lote (uma por pergunta, nunca uma por item)
# --------------------------------------------------------------------------------------


def _pares_verificados(
    conn: sqlite3.Connection, pares: Sequence[tuple[str, str]]
) -> dict[tuple[str, str], tuple[int, str | None]]:
    """``{(caminho, sha256): (id, gdrive_path)}`` das versões verificadas dos pares."""
    if not pares:
        return {}
    rows = conn.execute(
        "SELECT fv.original_path, fv.sha256, fv.id, fv.gdrive_path"
        " FROM (SELECT json_extract(value, '$[0]') AS path,"
        "              json_extract(value, '$[1]') AS sha"
        "       FROM json_each(?)) AS p"
        " JOIN file_version fv ON fv.original_path = p.path AND fv.sha256 = p.sha"
        " WHERE fv.verified = 1",
        (_json([p, s] for p, s in pares),),
    ).fetchall()
    return {(path, sha): (vid, gp) for path, sha, vid, gp in rows}


def _candidatos_alias(conn: sqlite3.Connection, shas: Sequence[str]) -> dict[str, str]:
    """``{sha256: gdrive_path}`` dos artefatos verificados no depósito (sem validar)."""
    if not shas:
        return {}
    rows = conn.execute(
        "SELECT sha256, gdrive_path FROM artifact"
        " WHERE sha256 IN (SELECT value FROM json_each(?))"
        " AND gdrive_verified_at IS NOT NULL AND gdrive_path IS NOT NULL",
        (_json(shas),),
    ).fetchall()
    return {sha: path.lstrip("/") for sha, path in rows if path}


def ultimo_escrito_por_caminho(
    conn: sqlite3.Connection, caminhos: Sequence[str]
) -> dict[str, str]:
    """SHA-256 da última versão ESCRITA (verificada, ``outcome='inserted'``) em cada
    caminho físico: quem é "dono" do objeto que está lá agora.

    A última é a de maior ``id`` (ordem de gravação), por ``row_number()``.
    """
    if not caminhos:
        return {}
    rows = conn.execute(
        "SELECT gdrive_path, sha256 FROM ("
        " SELECT gdrive_path, sha256,"
        "  row_number() OVER (PARTITION BY gdrive_path ORDER BY id DESC) AS rn"
        " FROM file_version"
        " WHERE verified = 1 AND outcome = 'inserted'"
        " AND gdrive_path IN (SELECT value FROM json_each(?))"
        ") WHERE rn = 1",
        (_json(caminhos),),
    ).fetchall()
    return dict(rows)


def caminhos_incertos(conn: sqlite3.Connection, caminhos: Sequence[str]) -> set[str]:
    """``original_path`` com versão verificada SEM ``gdrive_path`` (ledger carregado em
    que o objeto no depósito não é conhecido): o caminho não pode ser tratado como
    livre."""
    if not caminhos:
        return set()
    rows = conn.execute(
        "SELECT DISTINCT original_path FROM file_version"
        " WHERE verified = 1 AND gdrive_path IS NULL"
        " AND original_path IN (SELECT value FROM json_each(?))",
        (_json(caminhos),),
    ).fetchall()
    return {path for (path,) in rows}


def objeto_invalido(
    gdrive_path: str | None, sha: str, escritos: dict[str, str]
) -> bool:
    """O objeto de uma versão verificada não está mais (ou não se sabe onde está).

    Sem caminho, ou num caminho físico cuja última escrita (por ordem de gravação,
    ``id``) é de outro conteúdo. Caminhos de ``_versoes/`` são imutáveis.
    """
    if gdrive_path is None:
        return True
    return not is_versioned(gdrive_path) and escritos.get(gdrive_path) != sha


def _alias_validos(
    candidatos: dict[str, str], escritos: dict[str, str]
) -> dict[str, str]:
    return {
        sha: gp
        for sha, gp in candidatos.items()
        if is_versioned(gp) or escritos.get(gp) == sha
    }


@dataclass(frozen=True, slots=True)
class Decisao:
    """O que fazer com um par ``(original_path, sha256)`` antes do upload."""

    action: str  # skip | alias | upload
    gdrive_path: str | None = None
    diverted: bool = False
    reason: str | None = None


def planejar(
    conn: sqlite3.Connection, pares: Sequence[tuple[str, str]]
) -> list[Decisao]:
    """Decide, por par, ``skip`` (duplicado), ``alias`` ou ``upload`` (com o destino).

    Só lê. A ordem importa: o primeiro item de um caminho livre o reivindica e outro
    SHA-256 no mesmo caminho, no mesmo lote, é desviado.
    """
    verificados = _pares_verificados(conn, pares)
    pendentes = [par for par in pares if par not in verificados]
    candidatos = _candidatos_alias(conn, list(dict.fromkeys(s for _, s in pendentes)))
    gps_existentes = [gp for _id, gp in verificados.values() if gp]
    caminhos_a_ver = list(
        dict.fromkeys(
            [*candidatos.values(), *(p for p, _ in pendentes), *gps_existentes]
        )
    )
    escritos = ultimo_escrito_por_caminho(conn, caminhos_a_ver)
    incertos = caminhos_incertos(conn, list(dict.fromkeys(p for p, _ in pendentes)))
    alias = _alias_validos(candidatos, escritos)
    reivindicados: dict[str, str] = {}
    decisoes: list[Decisao] = []
    for path, sha in pares:
        if (path, sha) in verificados:
            gp = verificados[(path, sha)][1]
            if objeto_invalido(gp, sha, escritos):
                # a versão existe, mas o objeto dela foi sobrescrito (ou não se sabe
                # onde está): sobe de novo, no caminho imutável
                decisoes.append(
                    Decisao(
                        "upload",
                        gdrive_path=versioned_path(path, sha),
                        diverted=True,
                        reason="object-missing" if gp is None else "object-overwritten",
                    )
                )
            else:
                decisoes.append(Decisao("skip", reason="duplicate"))
        elif sha in alias:
            decisoes.append(Decisao("alias", gdrive_path=alias[sha], reason="alias"))
        elif (
            escritos.get(path, sha) != sha
            or path in incertos
            or reivindicados.get(path, sha) != sha
        ):
            decisoes.append(
                Decisao(
                    "upload",
                    gdrive_path=versioned_path(path, sha),
                    diverted=True,
                    reason="path-occupied",
                )
            )
        else:
            reivindicados[path] = sha
            decisoes.append(Decisao("upload", gdrive_path=path))
    return decisoes


# --------------------------------------------------------------------------------------
# Apoio à gravação do lote (usadas por ``batch``)
# --------------------------------------------------------------------------------------


def _resolver_execucoes(
    conn: sqlite3.Connection,
    items: Sequence[Any],
    agora: str,
    key_id: str | None,
) -> dict[str, int]:
    """``{run_uid: id}``; execução desconhecida vira uma linha provisória
    (``details.auto``) com o ``key_id`` de quem mandou o lote.

    A fila do cliente pode entregar o lote antes da abertura da execução: a versão não
    pode se perder por isso. ``POST runs`` preenche a linha provisória quando chegar.
    ``agora`` já está no formato do banco e deve ter sido lido dentro da transação.
    """
    uids = list(dict.fromkeys(str(i.run_uid) for i in items if i.run_uid is not None))
    if not uids:
        return {}

    def achar(procurados: Sequence[str]) -> dict[str, int]:
        rows = conn.execute(
            "SELECT run_uid, id FROM fetch_run"
            " WHERE run_uid IN (SELECT value FROM json_each(?))",
            (_json(procurados),),
        ).fetchall()
        return dict(rows)

    achadas = achar(uids)
    faltam = [u for u in uids if u not in achadas]
    if faltam:
        primeiro: dict[str, Any] = {}
        inicio: dict[str, Any] = {}
        for item in items:
            uid = None if item.run_uid is None else str(item.run_uid)
            if uid in faltam:
                primeiro.setdefault(uid, item)
                if uid not in inicio or item.observed_at < inicio[uid]:
                    inicio[uid] = item.observed_at
        conn.executemany(
            "INSERT INTO fetch_run (run_uid, fetcher, command, started_at, status,"
            " details, received_at, key_id)"
            " VALUES (?, ?, '(aberta pelo lote)', ?, 'running', ?, ?, ?)"
            " ON CONFLICT(run_uid) DO NOTHING",
            [
                (
                    uid,
                    primeiro[uid].source_id,
                    to_db(inicio[uid]),
                    json.dumps({"auto": True}),
                    agora,
                    key_id,
                )
                for uid in sorted(faltam)
            ],
        )
        achadas.update(achar(faltam))
    return achadas


def _reentregas(
    conn: sqlite3.Connection, ids: Sequence[uuid.UUID | str]
) -> dict[str, dict[str, Any]]:
    """``{event_id: resultado da primeira vez}`` dos ``event_id`` já gravados."""
    if not ids:
        return {}
    rows = conn.execute(
        "SELECT event_id, id, outcome, original_path, sha256, verified, gdrive_path"
        " FROM file_version WHERE event_id IN (SELECT value FROM json_each(?))",
        (_json(str(i) for i in ids),),
    ).fetchall()
    return {
        eid: {
            "version_id": vid,
            "outcome": outcome,
            "original_path": path,
            "sha256": digest,
            "verified": bool(verificada),
            "gdrive_path": gpath if verificada else None,
        }
        for eid, vid, outcome, path, digest, verificada, gpath in rows
    }


# --------------------------------------------------------------------------------------
# Rota 3
# --------------------------------------------------------------------------------------


def plan_batch(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``POST batch/plan``: decide, sem gravar, o que fazer com cada par."""
    raw = entry.read_body(request, "POST /ingest/batch/plan")
    pares = entry.parse_items(
        raw, "items", PlanItem, maximum=request.limits.batch_max_items
    )
    with db.read(conn):
        decisoes = planejar(conn, [(p.original_path, p.sha256) for p in pares])
    return Response(
        200,
        {
            "results": [
                {
                    "index": n,
                    "original_path": p.original_path,
                    "sha256": p.sha256,
                    "action": d.action,
                    "gdrive_path": d.gdrive_path,
                    "diverted": d.diverted,
                    "reason": d.reason,
                }
                for n, (p, d) in enumerate(zip(pares, decisoes, strict=True))
            ]
        },
    )
