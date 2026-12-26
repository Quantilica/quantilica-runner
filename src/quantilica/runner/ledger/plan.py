"""Vigente, plano e assinatura, com cache persistente preso a um token barato.

A conta é a do core (``select_current``, ``plan_signature``), a mesma que os
clientes usam em ``lake-plan``. O que este módulo acrescenta é o custo: cada
rodada do cliente é um processo, sem memória do cálculo anterior, e a escolha da
vigente de uma fonte grande leva segundos. Por isso o resultado fica no SQLite
(``plan_cache`` e ``plan_current``) preso a um **token** que se calcula em
milissegundos: enquanto o token não muda, o plano e as páginas saem do cache.

Três escopos:

* ``f:<fonte>``: uma fonte, a escolha só olha o histórico dela;
* ``s:<fontes>``: um conjunto de fontes, com a escolha sobre o histórico junto
  (um caminho em duas fontes fica com a versão mais nova);
* ``a:``: todas as fontes (só os planos; a lista de fontes é a que existe no
  banco, então não é fixa).

``resolve`` não escreve na transação de quem chama: lê num instantâneo, fecha-o,
calcula fora de qualquer transação e só então tenta gravar o cache, em melhor
esforço e com espera curta. Se a trava estiver ocupada o resultado é devolvido do
mesmo jeito, só não fica guardado. A conexão que chega a ``resolve`` e a
``known_signature`` não pode estar numa transação.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from quantilica.core.ledger import (
    Exclusions,
    LedgerVersion,
    PathExclusion,
    Selection,
    ShaExclusion,
    SourcePlan,
    applied_path_exclusions,
    plan_signature,
    select_current,
)

from . import db
from .clock import Clock, SystemClock, from_db, now_db
from .errors import LedgerProblem

#: Escopos ``s:`` e ``a:`` guardados ao mesmo tempo (LRU por ``built_at``).
MAX_CACHED_SCOPES = 24
#: Espera pela trava na gravação do cache; a leitura nunca depende dela.
CACHE_BUSY_TIMEOUT_MS = 200

VIEWS = ("current", "excluded")

#: ``(versões, maior id, reobservadas, maior reobserved_seq)`` de uma fonte.
SourceToken = tuple[int, int, int, int]


# --------------------------------------------------------------------------------------
# Resultado
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class VersionRow:
    """Uma vigente como a página precisa dela; datas no formato do banco."""

    version_id: int
    path: str
    sha256: str
    source_id: str
    size_bytes: int | None
    url: str
    dataset_id: str
    observed_at: str


@dataclass(frozen=True, slots=True)
class Page:
    """Uma página da lista; ``total`` é o da visão inteira."""

    items: list[VersionRow]
    total: int
    next_after: str | None


@dataclass(frozen=True, slots=True)
class _Computed:
    signature: str
    plans: dict[str, dict[str, Any]]
    current: list[VersionRow] | None
    excluded: list[VersionRow] | None


class Resolved:
    """O plano de um escopo e as páginas das vigentes dele.

    ``signature`` é a assinatura da lista de vigentes; ``plans`` tem o plano de
    cada fonte (na ordem pedida; ``a:`` em ordem alfabética). ``cached`` diz se a
    resposta veio do cache. ``page`` só existe nos escopos ``f:`` e ``s:``.
    """

    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        scope: str,
        token: str,
        signature: str,
        plans: dict[str, dict[str, Any]],
        cached: bool,
        rows: tuple[list[VersionRow], list[VersionRow]] | None,
        again: Any,
    ) -> None:
        self._conn = conn
        self._scope = scope
        self._token = token
        self._again = again
        self._rows = rows
        self.signature = signature
        self.plans = plans
        self.cached = cached

    @property
    def scope(self) -> str:
        return self._scope

    def page(
        self,
        after: str | None = None,
        limit: int | None = None,
        view: str = "current",
    ) -> Page:
        """Página da visão ``current`` ou ``excluded``, por caminho.

        ``after`` é exclusivo (``original_path > after``, ordem binária, igual a
        ``bisect_right`` sobre a lista ordenada por ponto de código). Sem ``limit``
        devolve tudo o que vem depois de ``after``.
        """
        if view not in VIEWS:
            raise ValueError(f"visão desconhecida: {view!r}")
        if self._scope.startswith("a:"):
            raise ValueError("o escopo 'a:' guarda só os planos, sem lista de vigentes")
        if self._rows is not None:
            lista = self._rows[0 if view == "current" else 1]
            return _page_of_list(lista, after, limit)
        current: Resolved = self
        for _ in range(3):
            found = current._page_from_cache(after, limit, view)
            if found is not None:
                return found
            # outro processo reconstruiu o cache depois do cálculo: só serve se o
            # plano é o mesmo; senão a paginação em curso perdeu o chão
            current = self._again()
            if current.signature != self.signature:
                raise _plan_changed(self.signature, current.signature)
            if current._rows is not None:
                return current.page(after, limit, view)
        raise _plan_changed(self.signature, current.signature)

    def _page_from_cache(
        self, after: str | None, limit: int | None, view: str
    ) -> Page | None:
        excluded = 0 if view == "current" else 1
        with db.read(self._conn) as conn:
            row = conn.execute(
                "SELECT token FROM plan_cache WHERE scope = ?", (self._scope,)
            ).fetchone()
            if row is None or row[0] != self._token:
                return None
            total = conn.execute(
                "SELECT count(*) FROM plan_current WHERE scope = ? AND excluded = ?",
                (self._scope, excluded),
            ).fetchone()[0]
            params: list[Any] = [self._scope, excluded]
            sql = (
                "SELECT v.id, c.original_path, v.sha256, v.source_id, a.size_bytes,"
                " v.url, v.dataset_id, v.observed_at"
                " FROM plan_current c JOIN file_version v ON v.id = c.version_id"
                " LEFT JOIN artifact a ON a.sha256 = v.sha256"
                " WHERE c.scope = ? AND c.excluded = ?"
            )
            if after is not None:
                sql += " AND c.original_path > ?"
                params.append(after)
            sql += " ORDER BY c.original_path"
            if limit is not None:
                sql += " LIMIT ?"
                params.append(limit + 1)
            rows = [VersionRow(*r) for r in conn.execute(sql, params).fetchall()]
        return _cut(rows, total, limit)


def _cut(rows: list[VersionRow], total: int, limit: int | None) -> Page:
    """Corta a linha extra lida (``limit + 1``) e decide o ``next_after``."""
    if limit is not None and len(rows) > limit:
        items = rows[:limit]
        return Page(items, total, items[-1].path if items else None)
    return Page(rows, total, None)


def _page_of_list(
    lista: list[VersionRow], after: str | None, limit: int | None
) -> Page:
    start = 0
    if after is not None:
        start = bisect_right([v.path for v in lista], after)
    rest = lista[start:] if limit is None else lista[start : start + limit + 1]
    return _cut(rest, len(lista), limit)


def _plan_changed(old: str, new: str) -> LedgerProblem:
    return LedgerProblem(
        412,
        type="conflict",
        title="O plano mudou",
        detail=(
            "A assinatura mudou durante a leitura paginada "
            f"({old[:16]}... -> {new[:16]}...); recomece pela primeira página."
        ),
        headers={"ETag": f'"{new}"'},
        signature=new,
    )


# --------------------------------------------------------------------------------------
# Token
# --------------------------------------------------------------------------------------


def source_tokens(
    conn: sqlite3.Connection, names: Sequence[str] | None
) -> dict[str, SourceToken]:
    """Token de cada fonte, de agregados de índice (sem renomeação: não existe aqui).

    Com ``names`` devolve exatamente essas fontes (a ausente é ``(0, 0, 0, 0)``).
    Sem ``names``, as que existem no banco: o conjunto de fontes faz parte do token.
    """
    if names is None:
        where = ""
        params: tuple[Any, ...] = ()
        and_where = ""
    else:
        where = " WHERE source_id IN (SELECT value FROM json_each(?))"
        and_where = " AND source_id IN (SELECT value FROM json_each(?))"
        params = (json.dumps(list(names), ensure_ascii=False),)
    tokens: dict[str, SourceToken] = {n: (0, 0, 0, 0) for n in names or ()}
    for source, count, top in conn.execute(
        "SELECT source_id, count(*), max(id) FROM file_version"
        f"{where} GROUP BY source_id",
        params,
    ):
        tokens[source] = (int(count), int(top), 0, 0)
    for source, count, top in conn.execute(
        "SELECT source_id, count(*), max(reobserved_seq) FROM file_version"
        f" WHERE reobserved_seq IS NOT NULL{and_where} GROUP BY source_id",
        params,
    ):
        old = tokens[source]
        tokens[source] = (old[0], old[1], int(count), int(top))
    return tokens


def exclusions_digest(conn: sqlite3.Connection) -> str:
    """Resumo das exclusões: trocar só o ``use_previous`` de uma delas o muda."""
    keys = [
        f"s:{sha}:{int(use_previous)}"
        for sha, use_previous in conn.execute(
            "SELECT sha256, use_previous FROM file_exclusion"
        )
    ]
    keys += [
        f"p:{path}:{sha}"
        for path, sha in conn.execute(
            "SELECT original_path, sha256 FROM file_exclusion_path"
        )
    ]
    keys.sort()
    return hashlib.sha256(",".join(keys).encode()).hexdigest()


def _token(conn: sqlite3.Connection, names: Sequence[str] | None) -> str:
    tokens = source_tokens(conn, names)
    material: list[Any] = [[name, *tokens[name]] for name in sorted(tokens)]
    material.append(exclusions_digest(conn))
    return hashlib.sha256(json.dumps(material, ensure_ascii=False).encode()).hexdigest()


# --------------------------------------------------------------------------------------
# Escopos
# --------------------------------------------------------------------------------------


def scope_of(sources: Sequence[str] | None, *, across: bool) -> str:
    """Nome do escopo: ``f:<fonte>``, ``s:<ordenadas, por \\n>`` ou ``a:``."""
    if sources is None:
        if not across:
            raise ValueError("sem fontes só vale com across=True (escopo 'a:')")
        return "a:"
    names = sorted(set(sources))
    if not names:
        raise ValueError("lista de fontes vazia")
    if across:
        return "s:" + "\n".join(names)
    if len(names) != 1:
        raise ValueError("across=False aceita uma fonte só")
    return "f:" + names[0]


def _names_of(scope: str) -> list[str] | None:
    if scope == "a:":
        return None
    body = scope[2:]
    return body.split("\n") if scope.startswith("s:") else [body]


# --------------------------------------------------------------------------------------
# Leitura e cálculo
# --------------------------------------------------------------------------------------

_ROW_SQL = (
    "SELECT fv.id, fv.original_path, fv.sha256, fv.source_id, fv.url,"
    " fv.observed_at, fv.created_at, a.size_bytes, fv.dataset_id"
    " FROM file_version fv LEFT JOIN artifact a ON a.sha256 = fv.sha256"
)


def load_exclusions(conn: sqlite3.Connection) -> Exclusions:
    return Exclusions.build(
        [
            ShaExclusion(sha.strip(), bool(use_previous), reason)
            for sha, reason, use_previous in conn.execute(
                "SELECT sha256, reason, use_previous FROM file_exclusion"
            )
        ],
        [
            PathExclusion(path, sha.strip(), reason)
            for path, sha, reason in conn.execute(
                "SELECT original_path, sha256, reason FROM file_exclusion_path"
            )
        ],
    )


def _load_rows(
    conn: sqlite3.Connection, names: Sequence[str] | None
) -> list[tuple[Any, ...]]:
    if names is None:
        return conn.execute(_ROW_SQL).fetchall()
    return conn.execute(
        _ROW_SQL + " WHERE fv.source_id IN (SELECT value FROM json_each(?))",
        (json.dumps(list(names), ensure_ascii=False),),
    ).fetchall()


def _versions(rows: list[tuple[Any, ...]]) -> list[LedgerVersion]:
    """``LedgerVersion`` das linhas; o ``payload`` leva o dataset e o texto da data."""
    return [
        LedgerVersion(
            original_path=path,
            sha256=sha.strip(),
            source_id=source,
            url=url or "",
            size_bytes=size,
            observed_at=from_db(observed),
            created_at=from_db(created),
            id=vid,
            payload=(dataset, observed),
        )
        for vid, path, sha, source, url, observed, created, size, dataset in rows
    ]


def _row_of(v: LedgerVersion) -> VersionRow:
    dataset, observed = v.payload
    return VersionRow(
        v.id, v.original_path, v.sha256, v.source_id, v.size_bytes, v.url, dataset,
        observed,
    )  # fmt: skip


def _plan_of_one(
    source: str, history: list[LedgerVersion], chosen: Selection, rules: Exclusions
) -> SourcePlan:
    return SourcePlan(
        source_id=source,
        signature=plan_signature(chosen.current),
        count=len(chosen.current),
        size_bytes=sum(v.size_bytes or 0 for v in chosen.current),
        without_size=sum(1 for v in chosen.current if v.size_bytes is None),
        excluded=len(chosen.excluded),
        path_excluded=len(applied_path_exclusions(history, rules)),
    )


def _plans_across(
    names: Sequence[str],
    history: list[LedgerVersion],
    chosen: Selection,
    rules: Exclusions,
) -> dict[str, dict[str, Any]]:
    applied = applied_path_exclusions(history, rules)
    plans: dict[str, dict[str, Any]] = {}
    for name in names:
        current = [v for v in chosen.current if v.source_id == name]
        plans[name] = SourcePlan(
            source_id=name,
            signature=plan_signature(current),
            count=len(current),
            size_bytes=sum(v.size_bytes or 0 for v in current),
            without_size=sum(1 for v in current if v.size_bytes is None),
            excluded=sum(1 for v in chosen.excluded if v.source_id == name),
            path_excluded=sum(1 for x in applied if x.source_id == name),
        ).to_dict()
    return plans


def _compute(scope: str, rows: list[tuple[Any, ...]], rules: Exclusions) -> _Computed:
    history = _versions(rows)
    chosen = select_current(history, rules)
    names = _names_of(scope)
    if scope.startswith("f:"):
        assert names is not None
        plan = _plan_of_one(names[0], history, chosen, rules)
        return _Computed(
            plan.signature,
            {names[0]: plan.to_dict()},
            [_row_of(v) for v in chosen.current],
            [_row_of(v) for v in chosen.excluded],
        )
    if names is None:
        names = sorted({v.source_id for v in chosen.selected})
    plans = _plans_across(names, history, chosen, rules)
    keep = scope.startswith("s:")
    return _Computed(
        plan_signature(chosen.current),
        plans,
        [_row_of(v) for v in chosen.current] if keep else None,
        [_row_of(v) for v in chosen.excluded] if keep else None,
    )


# --------------------------------------------------------------------------------------
# Cache
# --------------------------------------------------------------------------------------


def _cached(
    conn: sqlite3.Connection, scope: str, token: str
) -> tuple[str, dict[str, dict[str, Any]]] | None:
    row = conn.execute(
        "SELECT signature, plans_json FROM plan_cache WHERE scope = ? AND token = ?",
        (scope, token),
    ).fetchone()
    if row is None:
        return None
    return row[0], json.loads(row[1])


def known_signature(conn: sqlite3.Connection, source: str) -> str | None:
    """Assinatura da fonte se o cache está em dia, sem calcular nada.

    É o que permite responder 304 sem refazer a conta nem ler ``plan_current``.
    """
    scope = scope_of([source], across=False)
    with db.read(conn):
        found = _cached(conn, scope, _token(conn, [source]))
    return None if found is None else found[0]


def _store(
    conn: sqlite3.Connection,
    scope: str,
    token: str,
    computed: _Computed,
    clock: Clock,
    busy_timeout_ms: int,
) -> bool:
    """Grava o cache em melhor esforço. Só grava se o token ainda é o do cálculo."""
    previous = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
    db.set_busy_timeout(conn, busy_timeout_ms)
    try:
        with db.write(conn):
            if _token(conn, _names_of(scope)) != token:
                return False  # o ledger mudou no meio: o próximo pedido recalcula
            built_at = now_db(clock)  # lido depois da trava
            conn.execute("DELETE FROM plan_current WHERE scope = ?", (scope,))
            conn.execute("DELETE FROM plan_cache WHERE scope = ?", (scope,))
            conn.execute(
                "INSERT INTO plan_cache (scope, token, signature, plans_json, built_at)"
                " VALUES (?, ?, ?, ?, ?)",
                (
                    scope,
                    token,
                    computed.signature,
                    json.dumps(computed.plans, ensure_ascii=False),
                    built_at,
                ),
            )
            if computed.current is not None and computed.excluded is not None:
                conn.executemany(
                    "INSERT INTO plan_current (scope, excluded, original_path,"
                    " version_id) VALUES (?, ?, ?, ?)",
                    [(scope, 0, v.path, v.version_id) for v in computed.current]
                    + [(scope, 1, v.path, v.version_id) for v in computed.excluded],
                )
            _evict(conn, scope)
        return True
    except LedgerProblem as exc:
        if exc.status != 503:
            raise
        return False  # trava ocupada ou ambiente: a resposta sai sem guardar
    finally:
        db.set_busy_timeout(conn, previous)


def _evict(conn: sqlite3.Connection, keep: str) -> None:
    """Mantém no máximo ``MAX_CACHED_SCOPES`` escopos ``s:`` e ``a:``."""
    old = [
        r[0]
        for r in conn.execute(
            "SELECT scope FROM plan_cache WHERE substr(scope, 1, 2) <> 'f:'"
            " ORDER BY scope = ? DESC, built_at DESC, scope LIMIT -1 OFFSET ?",
            (keep, MAX_CACHED_SCOPES),
        )
    ]
    for scope in old:
        conn.execute("DELETE FROM plan_current WHERE scope = ?", (scope,))
        conn.execute("DELETE FROM plan_cache WHERE scope = ?", (scope,))


# --------------------------------------------------------------------------------------
# Entrada
# --------------------------------------------------------------------------------------


def resolve(
    conn: sqlite3.Connection,
    sources: Sequence[str] | None,
    *,
    across: bool,
    clock: Clock | None = None,
    cache_busy_timeout_ms: int = CACHE_BUSY_TIMEOUT_MS,
) -> Resolved:
    """Plano e vigentes do escopo pedido.

    * ``across=False`` e uma fonte: ``f:`` (``GET sources/{id}/plan`` e ``current``);
    * ``across=True`` e uma lista: ``s:`` (``current`` e ``plan`` com ``sources``);
    * ``across=True`` e ``sources=None``: ``a:`` (``GET plan`` sem filtro).

    Em ``s:`` os planos saem na ordem pedida (sem repetição). A conexão não pode
    estar numa transação.
    """
    scope = scope_of(sources, across=across)
    names = _names_of(scope)
    when = clock or SystemClock()

    def again() -> Resolved:
        return resolve(
            conn, sources, across=across, clock=when,
            cache_busy_timeout_ms=cache_busy_timeout_ms,
        )  # fmt: skip

    with db.read(conn):
        token = _token(conn, names)
        hit = _cached(conn, scope, token)
        if hit is None:
            rules = load_exclusions(conn)
            rows = _load_rows(conn, names)
    if hit is not None:
        signature, plans = hit
        return Resolved(
            conn, scope=scope, token=token, signature=signature,
            plans=_ordered(plans, sources, scope), cached=True, rows=None,
            again=again,
        )  # fmt: skip
    computed = _compute(scope, rows, rules)
    del rows
    _store(conn, scope, token, computed, when, cache_busy_timeout_ms)
    kept = (
        None
        if computed.current is None or computed.excluded is None
        else (computed.current, computed.excluded)
    )
    return Resolved(
        conn, scope=scope, token=token, signature=computed.signature,
        plans=_ordered(computed.plans, sources, scope), cached=False, rows=kept,
        again=again,
    )  # fmt: skip


def _ordered(
    plans: dict[str, dict[str, Any]], sources: Sequence[str] | None, scope: str
) -> dict[str, dict[str, Any]]:
    """Planos na ordem do pedido (``dict.fromkeys``), como o portal devolve."""
    if sources is None or scope.startswith("f:"):
        return plans
    return {name: plans[name] for name in dict.fromkeys(sources)}


__all__ = [
    "MAX_CACHED_SCOPES",
    "Page",
    "Resolved",
    "VersionRow",
    "known_signature",
    "resolve",
    "scope_of",
    "source_tokens",
]
