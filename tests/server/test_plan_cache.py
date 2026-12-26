"""Vigente, plano e cache persistente (``plan.resolve``), sem HTTP."""

from __future__ import annotations

import sqlite3
from datetime import timedelta
from typing import Any

import pytest
from quantilica.core.ledger import (
    Exclusions,
    PathExclusion,
    ShaExclusion,
    plan_across_sources,
    plan_signature,
    select_current,
    source_plan,
)
from support import synthetic
from support.factories import (
    T0,
    seed_exclusion_path,
    seed_exclusion_sha,
    seed_version,
    sha_of,
)

from quantilica.runner.ledger import clock, db, plan
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.errors import LedgerProblem


def at(minutes: int = 0, micro: int = 0) -> str:
    return clock.to_db(T0 + timedelta(minutes=minutes, microseconds=micro))


def add(
    conn: sqlite3.Connection,
    path: str,
    content: str,
    minute: int,
    source: str = "fonte",
    **kw: Any,
) -> int:
    conn.execute("BEGIN IMMEDIATE")
    try:
        return seed_version(
            conn,
            original_path=path,
            sha256=sha_of(content),
            observed_at=at(minute),
            source_id=source,
            **kw,
        )
    finally:
        conn.execute("COMMIT")


def tx(conn: sqlite3.Connection, fn: Any) -> Any:
    conn.execute("BEGIN IMMEDIATE")
    try:
        return fn()
    finally:
        conn.execute("COMMIT")


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    calls: list[int] = []
    original = plan.select_current

    def counting(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(plan, "select_current", counting)
    return calls


@pytest.fixture
def other(db_path: str) -> Any:
    connection = db.connect(db_path)
    yield connection
    connection.close()


# --- escopos e validação -------------------------------------------------------------


def test_scope_names() -> None:
    assert plan.scope_of(["b"], across=False) == "f:b"
    assert plan.scope_of(["b", "a", "b"], across=True) == "s:a\nb"
    assert plan.scope_of(None, across=True) == "a:"
    for bad in (
        lambda: plan.scope_of(None, across=False),
        lambda: plan.scope_of([], across=True),
        lambda: plan.scope_of(["a", "b"], across=False),
    ):
        with pytest.raises(ValueError):
            bad()


def test_page_rejects_unknown_view_and_all_scope(conn: sqlite3.Connection) -> None:
    add(conn, "fonte/a.csv", "x", 1)
    resolved = plan.resolve(conn, ["fonte"], across=False)
    with pytest.raises(ValueError):
        resolved.page(view="outra")
    everything = plan.resolve(conn, None, across=True)
    with pytest.raises(ValueError):
        everything.page()


# --- acerto, falha e o que o cache guarda ----------------------------------------------


def test_first_call_computes_and_second_hits(
    conn: sqlite3.Connection, spy: list[int]
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    add(conn, "fonte/a.csv", "a2", 2)
    add(conn, "fonte/b.csv", "b1", 1)
    first = plan.resolve(conn, ["fonte"], across=False)
    assert first.cached is False and len(spy) == 1
    second = plan.resolve(conn, ["fonte"], across=False)
    assert second.cached is True and len(spy) == 1
    assert second.signature == first.signature
    assert second.plans == first.plans
    assert first.plans["fonte"]["count"] == 2
    assert [v.path for v in second.page().items] == ["fonte/a.csv", "fonte/b.csv"]
    assert second.page().items[0].sha256 == sha_of("a2")


def test_cached_rows_are_stored_and_signature_matches_the_core(
    conn: sqlite3.Connection,
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    add(conn, "fonte/b.csv", "b1", 1)
    resolved = plan.resolve(conn, ["fonte"], across=False)
    row = conn.execute("SELECT scope, signature FROM plan_cache").fetchone()
    assert row == ("f:fonte", resolved.signature)
    assert conn.execute("SELECT count(*) FROM plan_current").fetchone()[0] == 2
    expected = plan_signature(
        select_current(
            [
                _lv("fonte/a.csv", "a1", 1),
                _lv("fonte/b.csv", "b1", 1),
            ]
        ).current
    )
    assert resolved.signature == expected


def _lv(path: str, content: str, minute: int, vid: int = 0) -> Any:
    from quantilica.core.ledger import LedgerVersion

    return LedgerVersion(
        original_path=path,
        sha256=sha_of(content),
        source_id="fonte",
        observed_at=T0 + timedelta(minutes=minute),
        id=vid,
    )


def test_hit_does_not_write(
    conn: sqlite3.Connection, other: sqlite3.Connection
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    plan.resolve(conn, ["fonte"], across=False)
    before = conn.execute("PRAGMA data_version").fetchone()[0]
    changes = other.total_changes
    for _ in range(3):
        resolved = plan.resolve(other, ["fonte"], across=False)
        resolved.page()
    assert other.total_changes == changes
    assert conn.execute("PRAGMA data_version").fetchone()[0] == before


def test_no_used_at_column_in_the_schema(conn: sqlite3.Connection) -> None:
    columns = [r[1] for r in conn.execute("PRAGMA table_info(plan_cache)")]
    assert "used_at" not in columns


def test_a_scope_with_no_source_gets_an_empty_plan(conn: sqlite3.Connection) -> None:
    resolved = plan.resolve(conn, ["vazia"], across=False)
    assert resolved.plans["vazia"]["count"] == 0
    assert resolved.signature == plan_signature([])
    assert resolved.page().items == [] and resolved.page().total == 0


def test_all_scope_keeps_only_the_plans(conn: sqlite3.Connection) -> None:
    add(conn, "a/x.csv", "x", 1, source="a")
    plan.resolve(conn, None, across=True)
    assert conn.execute("SELECT scope FROM plan_cache").fetchall() == [("a:",)]
    assert conn.execute("SELECT count(*) FROM plan_current").fetchone()[0] == 0


def test_deleting_a_scope_cascades_to_its_rows(conn: sqlite3.Connection) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    plan.resolve(conn, ["fonte"], across=False)
    conn.execute("DELETE FROM plan_cache")
    assert conn.execute("SELECT count(*) FROM plan_current").fetchone()[0] == 0


# --- token ---------------------------------------------------------------------------


def test_new_version_invalidates_only_its_source(
    conn: sqlite3.Connection, spy: list[int]
) -> None:
    add(conn, "a/x.csv", "x", 1, source="a")
    add(conn, "b/y.csv", "y", 1, source="b")
    plan.resolve(conn, ["a"], across=False)
    plan.resolve(conn, ["b"], across=False)
    assert len(spy) == 2
    add(conn, "a/x.csv", "x2", 2, source="a")
    assert plan.resolve(conn, ["b"], across=False).cached is True
    again = plan.resolve(conn, ["a"], across=False)
    assert again.cached is False and len(spy) == 3
    assert again.page().items[0].sha256 == sha_of("x2")


def test_reobservation_without_new_version_changes_the_token(
    conn: sqlite3.Connection,
) -> None:
    vid = add(conn, "fonte/a.csv", "a1", 1)
    first = plan.resolve(conn, ["fonte"], across=False)
    tx(
        conn,
        lambda: conn.execute(
            "UPDATE file_version SET observed_at = ?, reobserved_at = ?,"
            " reobserved_seq = 1 WHERE id = ?",
            (at(30), at(30), vid),
        ),
    )
    second = plan.resolve(conn, ["fonte"], across=False)
    assert second.cached is False
    assert second.page().items[0].observed_at == at(30)
    assert first.page().items[0].observed_at == at(1)


def test_exclusion_changes_invalidate_including_only_use_previous(
    conn: sqlite3.Connection,
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    add(conn, "fonte/a.csv", "a2", 2)
    first = plan.resolve(conn, ["fonte"], across=False)
    assert plan.resolve(conn, ["fonte"], across=False).cached is True
    tx(conn, lambda: seed_exclusion_sha(conn, sha256=sha_of("a2")))
    second = plan.resolve(conn, ["fonte"], across=False)
    assert second.cached is False and second.signature != first.signature
    assert second.page(view="excluded").items[0].sha256 == sha_of("a2")
    assert second.page(view="current").items == []
    # só o use_previous muda: o token muda e a vigente volta para a anterior
    tx(
        conn,
        lambda: conn.execute(
            "UPDATE file_exclusion SET use_previous = 1 WHERE sha256 = ?",
            (sha_of("a2"),),
        ),
    )
    third = plan.resolve(conn, ["fonte"], across=False)
    assert third.cached is False
    assert third.page().items[0].sha256 == sha_of("a1")
    assert third.signature != second.signature


def test_path_exclusion_changes_the_token(conn: sqlite3.Connection) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    plan.resolve(conn, ["fonte"], across=False)
    tx(
        conn,
        lambda: seed_exclusion_path(
            conn, original_path="fonte/a.csv", sha256=sha_of("a1")
        ),
    )
    after = plan.resolve(conn, ["fonte"], across=False)
    assert after.cached is False
    assert after.plans["fonte"]["path_excluded"] == 1
    assert after.plans["fonte"]["count"] == 0


def test_all_scope_token_sees_a_new_source(conn: sqlite3.Connection) -> None:
    add(conn, "a/x.csv", "x", 1, source="a")
    first = plan.resolve(conn, None, across=True)
    assert list(first.plans) == ["a"]
    assert plan.resolve(conn, None, across=True).cached is True
    add(conn, "b/y.csv", "y", 1, source="b")
    second = plan.resolve(conn, None, across=True)
    assert second.cached is False and list(second.plans) == ["a", "b"]


def test_all_scope_drops_an_absorbed_source(conn: sqlite3.Connection) -> None:
    add(conn, "comum/x.csv", "x1", 1, source="comex")
    add(conn, "comum/x.csv", "x2", 2, source="comexstat")
    resolved = plan.resolve(conn, None, across=True)
    assert list(resolved.plans) == ["comexstat"]
    both = plan.resolve(conn, ["comex", "comexstat"], across=True)
    assert both.plans["comex"]["count"] == 0
    assert both.plans["comexstat"]["count"] == 1


def test_known_signature_answers_without_computing(
    conn: sqlite3.Connection, spy: list[int]
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    assert plan.known_signature(conn, "fonte") is None
    resolved = plan.resolve(conn, ["fonte"], across=False)
    assert len(spy) == 1
    assert plan.known_signature(conn, "fonte") == resolved.signature
    assert len(spy) == 1
    add(conn, "fonte/a.csv", "a2", 2)
    assert plan.known_signature(conn, "fonte") is None
    assert len(spy) == 1


def test_source_tokens_shape(conn: sqlite3.Connection) -> None:
    add(conn, "a/x.csv", "x", 1, source="a")
    vid = add(conn, "a/y.csv", "y", 1, source="a", reobserved_seq=7)
    tokens = plan.source_tokens(conn, ["a", "ausente"])
    assert tokens == {"a": (2, vid, 1, 7), "ausente": (0, 0, 0, 0)}
    assert set(plan.source_tokens(conn, None)) == {"a"}


# --- conjunto, ordem pedida e LRU ------------------------------------------------------


def test_set_scope_answers_in_the_requested_order(
    conn: sqlite3.Connection, spy: list[int]
) -> None:
    add(conn, "a/x.csv", "x", 1, source="a")
    add(conn, "b/y.csv", "y", 1, source="b")
    add(conn, "c/z.csv", "z", 1, source="c")
    first = plan.resolve(conn, ["c", "a", "b"], across=True)
    assert list(first.plans) == ["c", "a", "b"]
    second = plan.resolve(conn, ["b", "c", "a", "b"], across=True)
    assert second.cached is True and len(spy) == 1
    assert list(second.plans) == ["b", "c", "a"]
    assert second.signature == first.signature
    assert [v.path for v in second.page().items] == ["a/x.csv", "b/y.csv", "c/z.csv"]


def test_lru_by_built_at_keeps_the_newest_24(
    db_path: str, conn: sqlite3.Connection
) -> None:
    manual = ManualClock()
    add(conn, "a/x.csv", "x", 1, source="a")
    for n in range(26):
        manual.advance(seconds=1)
        plan.resolve(conn, ["a", f"s{n:02d}"], across=True, clock=manual)
    scopes = [r[0] for r in conn.execute("SELECT scope FROM plan_cache ORDER BY scope")]
    assert len(scopes) == plan.MAX_CACHED_SCOPES
    assert "s:a\ns00" not in scopes and "s:a\ns01" not in scopes
    assert "s:a\ns25" in scopes
    assert conn.execute("SELECT count(*) FROM plan_current").fetchone()[0] == len(
        scopes
    )
    # o escopo de uma fonte não entra na conta
    manual.advance(seconds=1)
    plan.resolve(conn, ["a"], across=False, clock=manual)
    assert conn.execute("SELECT count(*) FROM plan_cache").fetchone()[0] == 25


def test_lru_keeps_the_scope_just_built_even_with_equal_built_at(
    conn: sqlite3.Connection,
) -> None:
    manual = ManualClock()  # o relógio não anda: todos com o mesmo built_at
    add(conn, "a/x.csv", "x", 1, source="a")
    for n in range(30):
        plan.resolve(conn, ["a", f"s{n:02d}"], across=True, clock=manual)
        assert conn.execute(
            "SELECT 1 FROM plan_cache WHERE scope = ?", (f"s:a\ns{n:02d}",)
        ).fetchone()


# --- trava e melhor esforço -------------------------------------------------------------


def test_lock_held_by_another_connection_still_answers_and_hit_still_reads(
    db_path: str, conn: sqlite3.Connection, other: sqlite3.Connection
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    add(conn, "fonte/b.csv", "b1", 1)
    add(conn, "outra/c.csv", "c1", 1, source="outra")
    cached = plan.resolve(conn, ["fonte"], across=False)
    other.execute("BEGIN IMMEDIATE")  # trava de escrita segurada
    try:
        # acerto: leitura continua respondendo com a trava segurada
        hit = plan.resolve(conn, ["fonte"], across=False)
        assert hit.cached is True and hit.signature == cached.signature
        assert [v.path for v in hit.page().items] == ["fonte/a.csv", "fonte/b.csv"]
        # falha: calcula, não consegue gravar e responde do mesmo jeito
        miss = plan.resolve(conn, ["outra"], across=False, cache_busy_timeout_ms=20)
        assert miss.cached is False
        assert [v.path for v in miss.page().items] == ["outra/c.csv"]
        assert miss.page().total == 1
    finally:
        other.execute("ROLLBACK")
    assert (
        conn.execute("SELECT 1 FROM plan_cache WHERE scope = 'f:outra'").fetchone()
        is None
    )
    # solta a trava: o próximo pedido guarda
    assert plan.resolve(conn, ["outra"], across=False).cached is False
    assert plan.resolve(conn, ["outra"], across=False).cached is True


def test_busy_timeout_is_restored_after_the_cache_write(
    conn: sqlite3.Connection,
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    before = conn.execute("PRAGMA busy_timeout").fetchone()[0]
    plan.resolve(conn, ["fonte"], across=False, cache_busy_timeout_ms=30)
    assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == before


def test_does_not_store_if_the_ledger_changed_during_the_computation(
    db_path: str,
    conn: sqlite3.Connection,
    other: sqlite3.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    original = plan._compute

    def racing(*args: Any, **kwargs: Any) -> Any:
        out = original(*args, **kwargs)
        add(other, "fonte/a.csv", "a2", 5)  # outro processo grava no meio
        return out

    monkeypatch.setattr(plan, "_compute", racing)
    stale = plan.resolve(conn, ["fonte"], across=False)
    monkeypatch.setattr(plan, "_compute", original)
    assert conn.execute("SELECT count(*) FROM plan_cache").fetchone()[0] == 0
    # a resposta é a do instantâneo (a1), nunca uma mistura
    assert stale.page().items[0].sha256 == sha_of("a1")
    fresh = plan.resolve(conn, ["fonte"], across=False)
    assert fresh.cached is False
    assert fresh.page().items[0].sha256 == sha_of("a2")
    assert fresh.signature != stale.signature


def test_write_reads_the_clock_after_the_lock(conn: sqlite3.Connection) -> None:
    add(conn, "fonte/a.csv", "a1", 1)
    manual = ManualClock()
    plan.resolve(conn, ["fonte"], across=False, clock=manual)
    built = conn.execute("SELECT built_at FROM plan_cache").fetchone()[0]
    assert built == clock.to_db(manual.now())


def test_non_busy_errors_from_the_cache_write_are_not_swallowed(
    conn: sqlite3.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    add(conn, "fonte/a.csv", "a1", 1)

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise LedgerProblem(500, type="internal-error", title="x")

    monkeypatch.setattr(plan, "_evict", broken)
    with pytest.raises(LedgerProblem):
        plan.resolve(conn, ["fonte"], across=False)
    assert conn.execute("SELECT count(*) FROM plan_cache").fetchone()[0] == 0


# --- páginas -------------------------------------------------------------------------


def _seed_many(conn: sqlite3.Connection, n: int = 7) -> list[str]:
    paths = sorted(f"fonte/{chr(97 + i)}.csv" for i in range(n))
    for i, path in enumerate(paths):
        add(conn, path, f"c{i}", i)
    return paths


@pytest.mark.parametrize("warm", [False, True])
def test_pages_follow_the_portal_arithmetic(
    conn: sqlite3.Connection, warm: bool
) -> None:
    paths = _seed_many(conn)
    if warm:
        plan.resolve(conn, ["fonte"], across=False)
    resolved = plan.resolve(conn, ["fonte"], across=False)
    assert resolved.cached is warm
    first = resolved.page(limit=3)
    assert [v.path for v in first.items] == paths[:3]
    assert (first.total, first.next_after) == (7, paths[2])
    second = resolved.page(after=first.next_after, limit=3)
    assert [v.path for v in second.items] == paths[3:6]
    assert second.next_after == paths[5]
    last = resolved.page(after=second.next_after, limit=3)
    assert [v.path for v in last.items] == paths[6:]
    assert last.next_after is None
    exact = resolved.page(after=paths[3], limit=3)
    assert [v.path for v in exact.items] == paths[4:]
    assert exact.next_after is None  # acabou exatamente na página
    whole = resolved.page()
    assert [v.path for v in whole.items] == paths and whole.next_after is None
    beyond = resolved.page(after="zzz", limit=3)
    assert beyond.items == [] and beyond.total == 7 and beyond.next_after is None
    between = resolved.page(after="fonte/b.csvx", limit=2)
    assert [v.path for v in between.items] == paths[2:4]


def test_page_fields_come_from_the_version_and_the_artifact(
    conn: sqlite3.Connection,
) -> None:
    conn.execute("BEGIN IMMEDIATE")
    content = sha_of("conteudo")
    conn.execute(
        "INSERT INTO artifact (sha256, size_bytes, first_seen_at, last_seen_at)"
        " VALUES (?, 4321, ?, ?)",
        (content, at(), at()),
    )
    vid = seed_version(
        conn,
        original_path="fonte/a.csv",
        sha256=content,
        observed_at=at(3, 250000),
        dataset_id="ds",
        url="https://exemplo.test/a",
    )
    conn.execute("COMMIT")
    for _ in range(2):  # frio e quente
        item = plan.resolve(conn, ["fonte"], across=False).page().items[0]
        assert item == plan.VersionRow(
            vid, "fonte/a.csv", content, "fonte", 4321, "https://exemplo.test/a",
            "ds", at(3, 250000),
        )  # fmt: skip


def test_binary_order_of_paths(conn: sqlite3.Connection) -> None:
    names = ["fonte/Zeta.csv", "fonte/alfa.csv", "fonte/ção.csv", "fonte/Ábaco.csv"]
    for i, path in enumerate(names):
        add(conn, path, f"c{i}", i)
    plan.resolve(conn, ["fonte"], across=False)
    got = [v.path for v in plan.resolve(conn, ["fonte"], across=False).page().items]
    assert got == sorted(names)
    after = plan.resolve(conn, ["fonte"], across=False).page(after="fonte/alfa.csv")
    assert [v.path for v in after.items] == ["fonte/Ábaco.csv", "fonte/ção.csv"]


def test_excluded_view_pages_too(conn: sqlite3.Connection) -> None:
    paths = _seed_many(conn, 4)
    tx(conn, lambda: seed_exclusion_sha(conn, sha256=sha_of("c1")))
    tx(conn, lambda: seed_exclusion_sha(conn, sha256=sha_of("c2")))
    for _ in range(2):
        resolved = plan.resolve(conn, ["fonte"], across=False)
        page = resolved.page(view="excluded", limit=1)
        assert [v.path for v in page.items] == [paths[1]]
        assert (page.total, page.next_after) == (2, paths[1])
        assert resolved.page(view="current").total == 2


def test_page_after_the_cache_was_rebuilt_with_the_same_plan(
    conn: sqlite3.Connection, other: sqlite3.Connection
) -> None:
    paths = _seed_many(conn, 4)
    plan.resolve(conn, ["fonte"], across=False)
    resolved = plan.resolve(conn, ["fonte"], across=False)
    assert resolved.cached is True
    # outro processo muda o ledger sem mudar o plano (uma versão idêntica em outra fonte)
    add(other, "alheia/z.csv", "z", 1, source="alheia")
    other.execute("UPDATE plan_cache SET token = 'velho'")
    page = resolved.page(limit=2)
    assert [v.path for v in page.items] == paths[:2]


def test_page_after_the_plan_changed_is_412(
    conn: sqlite3.Connection, other: sqlite3.Connection
) -> None:
    _seed_many(conn, 4)
    plan.resolve(conn, ["fonte"], across=False)
    resolved = plan.resolve(conn, ["fonte"], across=False)
    assert resolved.cached is True
    add(other, "fonte/novo.csv", "novo", 9)
    # enquanto ninguém reconstrói o cache, a página ainda é a do instantâneo
    assert len(resolved.page(limit=2).items) == 2
    plan.resolve(other, ["fonte"], across=False)  # outro processo reconstrói
    with pytest.raises(LedgerProblem) as raised:
        resolved.page(limit=2)
    problem = raised.value
    assert problem.status == 412 and problem.type == "conflict"
    assert problem.title == "O plano mudou"
    fresh = plan.resolve(conn, ["fonte"], across=False)
    assert problem.extra["signature"] == fresh.signature
    assert problem.headers["ETag"] == f'"{fresh.signature}"'


# --- prova contra o core ------------------------------------------------------------------


def _reference(history: synthetic.History, ids: list[int]) -> tuple[Any, Any]:
    versions = synthetic.reference_versions(history, ids)
    rules = Exclusions.build(
        [ShaExclusion(s, up, "motivo") for s, up in history.sha_exclusions],
        [
            PathExclusion(p, s, "motivo")
            for p, s in dict.fromkeys(history.path_exclusions)
        ],
    )
    return versions, rules


def _check_page(resolved: Any, chosen: Any) -> None:
    for view, expected in (("current", chosen.current), ("excluded", chosen.excluded)):
        page = resolved.page(view=view)
        assert page.total == len(expected)
        assert [v.version_id for v in page.items] == [v.id for v in expected]
        assert [v.path for v in page.items] == [v.original_path for v in expected]
        assert [v.sha256 for v in page.items] == [v.sha256 for v in expected]


def test_server_current_equals_core_on_random_histories(
    conn: sqlite3.Connection,
) -> None:
    for seed in range(200):
        conn.execute("BEGIN IMMEDIATE")
        synthetic.wipe(conn)
        history = synthetic.random_history(seed)
        ids = synthetic.write_history(conn, history)
        conn.execute("COMMIT")
        versions, rules = _reference(history, ids)
        names = sorted({v.source_id for v in versions})
        for name in names:
            own = [v for v in versions if v.source_id == name]
            ref = select_current(own, rules)
            for _ in range(2):  # frio e quente
                got = plan.resolve(conn, [name], across=False)
                expected = source_plan(name, versions, rules)
                assert got.plans == {name: expected.to_dict()}, (seed, name)
                assert got.signature == expected.signature, (seed, name)
                _check_page(got, ref)
        chosen_all = select_current(versions, rules)
        every = plan_across_sources(versions, rules)
        for _ in range(2):
            got_all = plan.resolve(conn, None, across=True)
            assert got_all.plans == {n: p.to_dict() for n, p in every.items()}, seed
            assert got_all.signature == plan_signature(chosen_all.current), seed
        picked = names[:3][::-1]
        together = plan_across_sources(versions, rules, sources=picked)
        history_of_picked = [v for v in versions if v.source_id in picked]
        chosen_set = select_current(history_of_picked, rules)
        for _ in range(2):
            got_set = plan.resolve(conn, picked, across=True)
            assert list(got_set.plans) == picked
            assert got_set.plans == {n: p.to_dict() for n, p in together.items()}, seed
            assert got_set.signature == plan_signature(chosen_set.current), seed
            _check_page(got_set, chosen_set)
