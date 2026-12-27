"""Gravação do lote (rota 4, ``POST batch``).

Numa transação só, com poucas consultas por lote (nunca uma por item), faz o que o
cliente fazia item a item: dedup, alias, desvio de caminho ocupado, gravação do
artefato e da versão, cura do duplicado e reobservação.

1. **Reentrega** (mesmo ``event_id`` já gravado): devolve o resultado da primeira
   vez, sem duplicar. O ``gdrive_path`` devolvido é o DESTA versão (nunca o do
   artefato).
2. **Duplicado**: já existe versão verificada do par ``(original_path, sha256)``.
   Não grava versão; renova ``artifact.last_seen_at``; preenche, só onde está nulo,
   os validadores e os metadados da origem da versão existente (a cura). Se a
   versão existente NÃO é a mais nova do caminho (A, B, A: a origem voltou ao
   conteúdo A), o ``observed_at`` dela sobe para o do item e ela volta a ser a
   vigente (``reobserved_at`` marca o fato). Quando já é a mais nova nada muda.
3. **Alias** (o cliente não subiu o arquivo: ``verified=false``): o conteúdo já está
   no depósito em outro caminho. Grava a versão como verificada, com o
   ``gdrive_path`` do objeto existente. Só vale se o objeto ainda é do SHA-256:
   caminho em ``_versoes/`` (imutável) ou a última versão ESCRITA
   (``outcome='inserted'``) naquele caminho físico tem o mesmo SHA-256.
4. **Inserido**: grava o artefato (cria ou renova) e a versão. ``verified=true`` com
   ``gdrive_path`` é o arquivo que o cliente acabou de subir; ``verified=false``
   fica pendente (sem ``gdrive_path`` na versão).

O ``gdrive_path`` de um item verificado é o ``original_path`` ou o caminho imutável
``_versoes/<fonte>/<sha256><sufixo>`` (422 em qualquer outro). Subir para o
``original_path`` quando outro SHA-256 é o último escrito nele (no banco ou antes,
no mesmo lote) é 422: o cliente devia ter pedido o destino em ``batch/plan``.

Concorrência: a decisão toda corre dentro do ``BEGIN IMMEDIATE``, depois de
reconferir a chave e de ler o relógio. Dois processos que mandam o mesmo lote
juntos não duplicam: o segundo espera a trava, lê o que o primeiro gravou e
devolve ``replayed``. Trava esgotada é 503 e nada é gravado.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from collections.abc import Iterable
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any

from quantilica.core.ledger_contract import BatchItem, is_versioned
from quantilica.core.ledger_contract.limits import BATCH_HARD_CAP

from . import auth, db, entry
from .auth import Caller, RequestFacts, Route
from .batch_plan import (
    _alias_validos,
    _candidatos_alias,
    _pares_verificados,
    _reentregas,
    _resolver_execucoes,
    caminhos_incertos,
    objeto_invalido,
    ultimo_escrito_por_caminho,
)
from .clock import to_db
from .entry import Request, Response
from .errors import LedgerProblem

_CAMPOS_DE_CURA = (
    "etag",
    "last_modified",
    "source_modified_at",
    "modified_source",
    "content_type",
    "content_length",
    "requested_url",
    "server_date",
)

_MENSAGEM_SEM_OBJETO = (
    "o objeto desta versão no Drive foi sobrescrito (ou o caminho "
    "é desconhecido): peça o destino em POST batch/plan, suba e "
    "reenvie com verified=true"
)


# --------------------------------------------------------------------------------------
# Auxiliares
# --------------------------------------------------------------------------------------


def _dumps(value: Any) -> str | None:
    return None if value is None else json.dumps(value, ensure_ascii=False)


def _db_date(value: datetime | None) -> str | None:
    return None if value is None else to_db(value)


def _json(values: list[Any]) -> str:
    return json.dumps(values, ensure_ascii=False)


def _desviado_para(gdrive_path: str | None) -> str | None:
    return gdrive_path if gdrive_path and is_versioned(gdrive_path) else None


def _ext(item: BatchItem) -> str | None:
    if item.ext is not None:
        return item.ext.lstrip(".") or None
    suffix = PurePosixPath(item.original_path).suffix.lstrip(".")
    return suffix or None


def _recusa(indice: int, campo: str, mensagem: str) -> LedgerProblem:
    return entry.invalid(
        f"items[{indice}].{campo}: {mensagem}. Nada foi gravado.",
        errors=[{"index": indice, "field": campo, "message": mensagem}],
    )


def _fundir(itens: list[BatchItem]) -> list[BatchItem]:
    """Um item por par ``(caminho, sha256)``: o primeiro valor não nulo de cada
    campo de cura e a maior hora de evento."""
    por_par: dict[tuple[str, str], BatchItem] = {}
    for item in itens:
        par = (item.original_path, item.sha256)
        base = por_par.get(par)
        if base is None:
            por_par[par] = item
            continue
        mudancas: dict[str, Any] = {}
        for campo in _CAMPOS_DE_CURA:
            if getattr(base, campo) is None and getattr(item, campo) is not None:
                mudancas[campo] = getattr(item, campo)
        if item.observed_at > base.observed_at:
            mudancas["observed_at"] = item.observed_at
        por_par[par] = base.model_copy(update=mudancas) if mudancas else base
    return list(por_par.values())


# --------------------------------------------------------------------------------------
# Cura e reobservação do duplicado
# --------------------------------------------------------------------------------------


def _curar(
    conn: sqlite3.Connection,
    duplicados: list[BatchItem],
    fontes: Iterable[str] | None = None,
) -> set[tuple[str, str]]:
    """Preenche o que falta (só onde está nulo) na versão verificada repetida.

    Só toca versões das ``fontes`` dadas (as da lista de coleta da chave; ``None``
    não filtra). Devolve os pares em que alguma coluna foi de fato preenchida.
    """
    curados: set[tuple[str, str]] = set()
    lista = None if fontes is None else _json(sorted(fontes))
    for item in duplicados:
        cursor = conn.execute(
            "UPDATE file_version SET"
            " etag = COALESCE(etag, ?1),"
            " last_modified = COALESCE(last_modified, ?2),"
            " source_modified_at = COALESCE(source_modified_at, ?3),"
            " modified_source = CASE WHEN source_modified_at IS NULL"
            "   AND ?3 IS NOT NULL THEN ?4 ELSE modified_source END,"
            " content_type = COALESCE(content_type, ?5),"
            " content_length = COALESCE(content_length, ?6),"
            " requested_url = COALESCE(requested_url, ?7),"
            " server_date = COALESCE(server_date, ?8)"
            " WHERE original_path = ?9 AND sha256 = ?10 AND verified = 1"
            " AND (?11 IS NULL OR source_id IN (SELECT value FROM json_each(?11)))"
            " AND ((etag IS NULL AND ?1 IS NOT NULL)"
            "   OR (last_modified IS NULL AND ?2 IS NOT NULL)"
            "   OR (source_modified_at IS NULL AND ?3 IS NOT NULL)"
            "   OR (content_type IS NULL AND ?5 IS NOT NULL)"
            "   OR (content_length IS NULL AND ?6 IS NOT NULL)"
            "   OR (requested_url IS NULL AND ?7 IS NOT NULL)"
            "   OR (server_date IS NULL AND ?8 IS NOT NULL))",
            (
                item.etag,
                _db_date(item.last_modified),
                _db_date(item.source_modified_at),
                item.modified_source,
                item.content_type,
                item.content_length,
                item.requested_url,
                _db_date(item.server_date),
                item.original_path,
                item.sha256,
                lista,
            ),
        )
        if cursor.rowcount:
            curados.add((item.original_path, item.sha256))
    return curados


def _reobservar(
    conn: sqlite3.Connection,
    duplicados: list[BatchItem],
    agora_db: str,
    fontes: Iterable[str] | None = None,
) -> set[tuple[str, str]]:
    """A→B→A: o duplicado de uma versão que NÃO é a mais nova a traz de volta.

    Sobe o ``observed_at`` dela para o do item (nunca desce), só se existe no
    caminho outra versão (de outro conteúdo, da MESMA fonte) mais nova que ela. Se
    já é a mais nova, não toca em nada. O número de ordem vem do contador em
    ``meta``, incrementado na transação. Devolve os pares atualizados.
    """
    trazidos: set[tuple[str, str]] = set()
    lista = None if fontes is None else _json(sorted(fontes))
    for item in duplicados:
        observado = to_db(item.observed_at)
        row = conn.execute(
            "SELECT fv.id FROM file_version fv"
            " WHERE fv.original_path = ? AND fv.sha256 = ? AND fv.verified = 1"
            " AND ? > fv.observed_at"
            " AND (?4 IS NULL OR fv.source_id IN (SELECT value FROM json_each(?4)))"
            " AND EXISTS (SELECT 1 FROM file_version o"
            "   WHERE o.original_path = fv.original_path AND o.sha256 <> fv.sha256"
            "   AND o.source_id = fv.source_id"
            "   AND (o.observed_at, o.id) > (fv.observed_at, fv.id))",
            (item.original_path, item.sha256, observado, lista),
        ).fetchone()
        if row is None:
            continue
        seq = conn.execute(
            "UPDATE meta SET value = CAST(value AS INTEGER) + 1"
            " WHERE key = 'reobserved_seq' RETURNING CAST(value AS INTEGER)"
        ).fetchone()[0]
        conn.execute(
            "UPDATE file_version SET observed_at = ?, reobserved_at = ?,"
            " reobserved_seq = ? WHERE id = ?",
            (observado, agora_db, seq, row[0]),
        )
        trazidos.add((item.original_path, item.sha256))
    return trazidos


# --------------------------------------------------------------------------------------
# Gravação
# --------------------------------------------------------------------------------------


def registrar(
    conn: sqlite3.Connection,
    items: list[BatchItem],
    *,
    agora: datetime,
    key_id: str | None,
    runs: dict[str, int] | None = None,
    fontes: Iterable[str] | None = None,
) -> list[dict[str, Any]]:
    """Grava o lote (na transação do chamador) e devolve o resultado de cada item.

    Cada resultado: ``outcome`` (``inserted``, ``duplicate`` ou ``alias``),
    ``verified`` (esta versão está confirmada no depósito; um duplicado cujo objeto
    foi sobrescrito ou é desconhecido volta ``verified=false`` e
    ``object_ok=false``), ``replayed`` (reentrega de um ``event_id`` já gravado),
    ``version_id``, ``gdrive_path`` (onde está o objeto DESTA versão; só se ela é
    verificada), ``diverted_to`` (caminho em ``_versoes/``), ``healed`` (a cura
    preencheu algum campo), ``reobserved`` (a versão voltou a ser a mais nova do
    caminho), ``repaired`` e ``warnings``. A ordem é a dos itens recebidos.

    ``agora`` é o instante lido depois do ``BEGIN IMMEDIATE``. ``runs`` é o
    ``{run_uid: id}`` já resolvido (quando o chamador o resolveu antes). ``fontes``
    limita a cura, a reobservação e o reparo às versões dessas fontes (a lista de
    coleta da chave); ``None`` não filtra.
    """
    agora_db = to_db(agora)
    if runs is None:
        runs = _resolver_execucoes(conn, items, agora_db, key_id)
    reentregas = _reentregas(conn, [i.event_id for i in items])

    novos = [i for i in items if str(i.event_id) not in reentregas]
    verificados = _pares_verificados(conn, [(i.original_path, i.sha256) for i in novos])
    sem_upload = [
        i
        for i in novos
        if not i.verified and (i.original_path, i.sha256) not in verificados
    ]
    candidatos = _candidatos_alias(
        conn, list(dict.fromkeys(i.sha256 for i in sem_upload))
    )
    gps_existentes = [gp for _id, gp in verificados.values() if gp]
    escritos = ultimo_escrito_por_caminho(
        conn,
        list(
            dict.fromkeys(
                [
                    *candidatos.values(),
                    *(i.gdrive_path for i in novos if i.gdrive_path),
                    *gps_existentes,
                ]
            )
        ),
    )
    incertos = caminhos_incertos(
        conn, list(dict.fromkeys(i.gdrive_path for i in novos if i.gdrive_path))
    )
    alias_validos = _alias_validos(candidatos, escritos)
    reparos: list[tuple[int, BatchItem]] = []

    resultados: list[dict[str, Any]] = [{} for _ in items]
    a_inserir: list[tuple[int, BatchItem, str, str | None]] = []
    duplicados: list[tuple[int, BatchItem]] = []
    gp_no_lote: dict[tuple[str, str], str | None] = {}
    escrito_no_lote: dict[str, str] = {}
    alias_do_lote: dict[str, str] = {}

    for n, item in enumerate(items):
        base: dict[str, Any] = {
            "index": n,
            "event_id": str(item.event_id),
            "original_path": item.original_path,
            "sha256": item.sha256,
            "replayed": False,
            "verified": False,
            "object_ok": True,
            "version_id": None,
            "gdrive_path": None,
            "diverted_to": None,
            "healed": False,
            "reobserved": False,
            "repaired": False,
            "warnings": [],
        }
        resultados[n] = base
        previa = reentregas.get(str(item.event_id))
        if previa is not None:
            base.update(
                outcome=previa["outcome"],
                replayed=True,
                verified=previa["verified"],
                version_id=previa["version_id"],
                gdrive_path=previa["gdrive_path"],
                diverted_to=_desviado_para(previa["gdrive_path"]),
            )
            if (previa["original_path"], previa["sha256"]) != (
                item.original_path,
                item.sha256,
            ):
                base["warnings"].append(
                    "event_id já usado por outro caminho ou conteúdo: devolvido o "
                    "resultado do primeiro envio, este item NÃO foi gravado"
                )
            continue
        par = (item.original_path, item.sha256)
        if par in verificados or par in gp_no_lote:
            existente = verificados.get(par)
            base.update(
                outcome="duplicate",
                verified=True,
                gdrive_path=existente[1] if existente else gp_no_lote[par],
                version_id=existente[0] if existente else None,
            )
            if existente is not None and objeto_invalido(
                existente[1], item.sha256, escritos
            ):
                if item.verified:
                    # o cliente subiu o objeto de novo (destino de batch/plan): a
                    # versão existente passa a apontar para ele (nada de versão nova)
                    destino = item.gdrive_path
                    assert destino is not None
                    dono = escrito_no_lote.get(destino) or escritos.get(destino)
                    if (dono is not None and dono != item.sha256) or (
                        destino in incertos and destino == item.original_path
                    ):
                        raise _recusa(
                            n,
                            "gdrive_path",
                            f"o caminho {destino} já guarda outro conteúdo; peça o "
                            "destino em POST batch/plan antes do upload",
                        )
                    escrito_no_lote[destino] = item.sha256
                    base.update(gdrive_path=destino, repaired=True)
                    reparos.append((n, item))
                else:
                    # sem objeto válido no depósito: o par existe no ledger, mas o
                    # cliente NÃO pode tratá-lo como confirmado
                    base.update(gdrive_path=None, verified=False, object_ok=False)
                    base["warnings"].append(_MENSAGEM_SEM_OBJETO)
            base["diverted_to"] = _desviado_para(base["gdrive_path"])
            duplicados.append((n, item))
            continue
        if item.verified:
            destino = item.gdrive_path
            assert destino is not None
            dono = escrito_no_lote.get(destino) or escritos.get(destino)
            if (dono is not None and dono != item.sha256) or (
                dono is None and destino in incertos and destino == item.original_path
            ):
                raise _recusa(
                    n,
                    "gdrive_path",
                    f"o caminho {destino} já guarda outro conteúdo; peça o destino "
                    "em POST batch/plan antes do upload",
                )
            escrito_no_lote[destino] = item.sha256
            alias_do_lote.setdefault(item.sha256, destino)
            base.update(
                outcome="inserted",
                verified=True,
                gdrive_path=destino,
                diverted_to=_desviado_para(destino),
            )
            gp_no_lote[par] = destino
            a_inserir.append((n, item, "inserted", destino))
        elif item.sha256 in alias_validos or item.sha256 in alias_do_lote:
            destino = alias_validos.get(item.sha256) or alias_do_lote[item.sha256]
            base.update(
                outcome="alias",
                verified=True,
                gdrive_path=destino,
                diverted_to=_desviado_para(destino),
            )
            gp_no_lote[par] = destino
            a_inserir.append((n, item, "alias", destino))
        else:
            base["outcome"] = "inserted"
            a_inserir.append((n, item, "inserted", None))

    _gravar_artefatos(conn, agora_db, a_inserir, duplicados, reparos)
    if a_inserir:
        _gravar_versoes(
            conn,
            agora_db,
            key_id,
            runs,
            a_inserir,
            resultados,
            duplicados,
            escritos,
        )

    lista_fontes = None if fontes is None else _json(sorted(fontes))
    # Reparo do objeto sobrescrito: a versão existente passa a apontar para o novo.
    for _n, item in reparos:
        conn.execute(
            "UPDATE file_version SET gdrive_path = ?, outcome = 'inserted'"
            " WHERE original_path = ? AND sha256 = ? AND verified = 1"
            " AND (?4 IS NULL OR source_id IN (SELECT value FROM json_each(?4)))",
            (item.gdrive_path, item.original_path, item.sha256, lista_fontes),
        )
    # Duplicados: cura a versão que eles repetem e, se ela deixou de ser a mais nova
    # do caminho (A, B, A), a traz de volta.
    if duplicados:
        itens_dup = _fundir([i for _n, i in duplicados])
        curados = _curar(conn, itens_dup, fontes)
        trazidos = _reobservar(conn, itens_dup, agora_db, fontes)
        for n, item in duplicados:
            par = (item.original_path, item.sha256)
            resultados[n]["healed"] = par in curados
            resultados[n]["reobserved"] = par in trazidos
    return resultados


def _gravar_artefatos(
    conn: sqlite3.Connection,
    agora_db: str,
    a_inserir: list[tuple[int, BatchItem, str, str | None]],
    duplicados: list[tuple[int, BatchItem]],
    reparos: list[tuple[int, BatchItem]],
) -> None:
    """Um upsert por SHA-256, em ordem fixa. Os duplicados entram com contagem zero
    (só renovam ``last_seen_at``)."""
    agregados: dict[str, dict[str, Any]] = {}

    def _linha(item: BatchItem) -> dict[str, Any]:
        linha = agregados.get(item.sha256)
        if linha is None:
            linha = agregados[item.sha256] = {
                "sha256": item.sha256,
                "size_bytes": item.size_bytes,
                "ext": _ext(item),
                "fingerprint": item.fingerprint
                or (item.manifest or {}).get("fingerprint"),
                "source_meta": item.source_meta
                or (item.manifest or {}).get("source_meta"),
                "gdrive_path": None,
                "gdrive_verified_at": None,
                "ref_count": 0,
            }
        return linha

    for _n, item, outcome, _destino in a_inserir:
        linha = _linha(item)
        linha["ref_count"] += 1
        if outcome == "inserted" and item.verified:
            linha["gdrive_path"] = item.gdrive_path
            linha["gdrive_verified_at"] = agora_db
    for _n, item in duplicados:
        _linha(item)
    for _n, item in reparos:
        linha = _linha(item)
        linha["gdrive_path"] = item.gdrive_path
        linha["gdrive_verified_at"] = agora_db
    for sha in sorted(agregados):
        linha = agregados[sha]
        conn.execute(
            "INSERT INTO artifact (sha256, size_bytes, gdrive_path, ext, fingerprint,"
            " source_meta, first_seen_at, last_seen_at, ref_count, gdrive_verified_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT (sha256) DO UPDATE SET"
            " last_seen_at = excluded.last_seen_at,"
            " ref_count = artifact.ref_count + excluded.ref_count,"
            " gdrive_path = CASE WHEN excluded.gdrive_verified_at IS NOT NULL"
            "   THEN excluded.gdrive_path ELSE artifact.gdrive_path END,"
            " gdrive_verified_at = COALESCE(excluded.gdrive_verified_at,"
            "   artifact.gdrive_verified_at)",
            (
                sha,
                linha["size_bytes"],
                linha["gdrive_path"],
                linha["ext"],
                _dumps(linha["fingerprint"]),
                _dumps(linha["source_meta"]),
                agora_db,
                agora_db,
                linha["ref_count"],
                linha["gdrive_verified_at"],
            ),
        )


def _gravar_versoes(
    conn: sqlite3.Connection,
    agora_db: str,
    key_id: str | None,
    runs: dict[str, int],
    a_inserir: list[tuple[int, BatchItem, str, str | None]],
    resultados: list[dict[str, Any]],
    duplicados: list[tuple[int, BatchItem]],
    escritos: dict[str, str],
) -> None:
    """Versões: ``ON CONFLICT DO NOTHING`` pega a corrida (mesmo evento ou mesmo par
    verificado). Uma linha por vez: ``executemany`` não devolve ``RETURNING``."""
    gravadas: dict[str, int] = {}
    ordenadas = sorted(
        a_inserir,
        key=lambda t: (t[1].original_path, t[1].sha256, str(t[1].event_id)),
    )
    for _n, item, outcome, destino in ordenadas:
        row = conn.execute(
            "INSERT INTO file_version (event_id, observed_at, sha256, run_id,"
            " source_id, dataset_id, original_path, url, etag, last_modified,"
            " size_bytes, manifest, verified, outcome, gdrive_path, created_at,"
            " source_modified_at, modified_source, content_type, content_length,"
            " requested_url, server_date, key_id)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
            " ?, ?) ON CONFLICT DO NOTHING RETURNING id",
            (
                str(item.event_id),
                to_db(item.observed_at),
                item.sha256,
                runs.get(str(item.run_uid)) if item.run_uid else None,
                item.source_id,
                item.dataset_id,
                item.original_path,
                item.url,
                item.etag,
                _db_date(item.last_modified),
                item.size_bytes,
                _dumps(item.manifest),
                int(destino is not None),
                outcome,
                destino,
                agora_db,
                _db_date(item.source_modified_at),
                item.modified_source,
                item.content_type,
                item.content_length,
                item.requested_url,
                _db_date(item.server_date),
                key_id,
            ),
        ).fetchone()
        if row is not None:
            gravadas[str(item.event_id)] = row[0]
    perdidas = [t for t in a_inserir if str(t[1].event_id) not in gravadas]
    for n, item, _outcome, _destino in a_inserir:
        if str(item.event_id) in gravadas:
            resultados[n]["version_id"] = gravadas[str(item.event_id)]
    if not perdidas:
        return
    # Outra gravação ocupou o mesmo evento (reentrega) ou o mesmo par verificado.
    outras = _reentregas(conn, [t[1].event_id for t in perdidas])
    do_par = _pares_verificados(
        conn, [(t[1].original_path, t[1].sha256) for t in perdidas]
    )
    for n, item, _outcome, _destino in perdidas:
        previa = outras.get(str(item.event_id))
        if previa is not None:
            resultados[n].update(
                outcome=previa["outcome"],
                replayed=True,
                verified=previa["verified"],
                version_id=previa["version_id"],
                gdrive_path=previa["gdrive_path"],
                diverted_to=_desviado_para(previa["gdrive_path"]),
            )
            continue
        existente = do_par.get((item.original_path, item.sha256))
        # a mesma regra do ramo principal: sem objeto válido no depósito o duplicado
        # NÃO vale como confirmado
        sem_objeto = (
            existente is None
            or existente[1] is None
            or objeto_invalido(existente[1], item.sha256, escritos)
        )
        resultados[n].update(
            outcome="duplicate",
            verified=not sem_objeto,
            object_ok=not sem_objeto,
            version_id=existente[0] if existente else None,
            gdrive_path=None if sem_objeto or existente is None else existente[1],
            diverted_to=None
            if sem_objeto or existente is None
            else _desviado_para(existente[1]),
        )
        if sem_objeto:
            resultados[n]["warnings"].append(_MENSAGEM_SEM_OBJETO)
        duplicados.append((n, item))
    # O artefato contou uma versão que não entrou: desfaz a contagem.
    por_sha: dict[str, int] = {}
    for _n, item, _o, _d in perdidas:
        por_sha[item.sha256] = por_sha.get(item.sha256, 0) + 1
    for sha, k in sorted(por_sha.items()):
        conn.execute(
            "UPDATE artifact SET ref_count = max(ref_count - ?, 0) WHERE sha256 = ?",
            (k, sha),
        )


def contagens(resultados: list[dict[str, Any]]) -> dict[str, int]:
    """Totais por resultado: ``inserted``, ``duplicate``, ``alias``, ``replayed``,
    ``healed``, ``reobserved`` e ``repaired``."""
    total = {
        "inserted": 0,
        "duplicate": 0,
        "alias": 0,
        "replayed": 0,
        "healed": 0,
        "reobserved": 0,
        "repaired": 0,
    }
    for r in resultados:
        total[r["outcome"]] += 1
        total["replayed"] += 1 if r["replayed"] else 0
        total["healed"] += 1 if r["healed"] else 0
        total["reobserved"] += 1 if r["reobserved"] else 0
        total["repaired"] += 1 if r["repaired"] else 0
    return total


# --------------------------------------------------------------------------------------
# Rota 4
# --------------------------------------------------------------------------------------


def _owners_of_cited_runs(
    conn: sqlite3.Connection, items: list[BatchItem]
) -> list[str | None]:
    """``key_id`` de cada ``run_uid`` citado que já existe (``None``: sem dono)."""
    uids = list(dict.fromkeys(str(i.run_uid) for i in items if i.run_uid is not None))
    if not uids:
        return []
    rows = conn.execute(
        "SELECT key_id FROM fetch_run"
        " WHERE run_uid IN (SELECT value FROM json_each(?))",
        (_json(uids),),
    ).fetchall()
    return [key for (key,) in rows]


def _conferir_escopo(
    conn: sqlite3.Connection, caller: Caller, items: list[BatchItem]
) -> None:
    """Recusa (403, nada gravado) o lote que agiria sobre versão de fonte fora da
    lista de coleta da chave: o par verificado ``(caminho, sha256)`` ou o
    ``event_id`` de uma versão que já existe em outra fonte. Compartilhar só o
    caminho não basta: inserir conteúdo novo ali não toca a versão alheia.

    Consequência para quem configura as chaves: fontes que gravam no mesmo caminho
    com o mesmo conteúdo precisam estar na lista de coleta da mesma chave."""
    pares = list(dict.fromkeys((i.original_path, i.sha256) for i in items))
    rows = conn.execute(
        "SELECT fv.source_id FROM json_each(?1) AS p"
        " JOIN file_version fv ON fv.original_path = json_extract(p.value, '$[0]')"
        "   AND fv.sha256 = json_extract(p.value, '$[1]') AND fv.verified = 1"
        " UNION"
        " SELECT source_id FROM file_version"
        " WHERE event_id IN (SELECT value FROM json_each(?2))",
        (
            _json([[p, s] for p, s in pares]),
            _json([str(i.event_id) for i in items]),
        ),
    ).fetchall()
    recusadas = sorted({s for (s,) in rows if s not in caller.collect})
    if recusadas:
        raise auth.forbidden(
            "Fontes fora da lista de coleta desta chave: " + ", ".join(recusadas) + ". "
            "Fontes que gravam o mesmo caminho com o mesmo conteúdo precisam estar "
            "na lista de coleta da mesma chave: inclua-as na chave que envia ou "
            "colete-as pelo mesmo host.",
            sources=recusadas,
        )


def write_batch(conn: sqlite3.Connection, caller: Caller, request: Request) -> Response:
    """``POST batch``: grava o lote numa transação, idempotente por ``event_id``."""
    raw = entry.read_body(request, "POST /ingest/batch")
    maximum = min(request.limits.batch_max_items, BATCH_HARD_CAP)
    items = entry.parse_items(raw, "items", BatchItem, maximum=maximum)
    vistos: set[uuid.UUID] = set()
    for indice, item in enumerate(items):
        if item.event_id in vistos:
            raise _recusa(indice, "event_id", "repetido no lote")
        vistos.add(item.event_id)
    with db.write(conn):
        caller = auth.recheck(conn, caller)
        now = request.clock.now()
        auth.authorize(
            caller,
            Route.BATCH,
            RequestFacts(
                sources=[i.source_id for i in items],
                cited_run_key_ids=_owners_of_cited_runs(conn, items),
            ),
        )
        _conferir_escopo(conn, caller, items)
        resultados = registrar(
            conn, items, agora=now, key_id=caller.key_id, fontes=caller.collect
        )
    return Response(200, {"results": resultados, "counts": contagens(resultados)})
