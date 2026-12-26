"""Matriz de autorização: o que cada rota exige da chave."""

from __future__ import annotations

import sqlite3

import pytest
from support import factories

from quantilica.runner.ledger import auth
from quantilica.runner.ledger.auth import Caller, RequestFacts, Route, authorize
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.errors import LedgerProblem

COLLECTOR = Caller(
    key_id="aaaa0001",
    name="coletor",
    collect=frozenset({"anac", "ibge"}),
    convert=frozenset({"ibge"}),
)
POLICY_KEY = Caller(key_id="aaaa0002", name="politica", policy=True)
BARE = Caller(key_id="aaaa0003", name="vazia")

OPEN_ROUTES = [
    Route.OPEN_RUN,
    Route.BATCH_PLAN,
    Route.LEASE_LIST,
    Route.PLAN_LOOKUP,
    Route.PLAN_ACROSS,
    Route.SOURCE_PLAN,
    Route.CURRENT_MANY,
    Route.CURRENT_ONE,
    Route.LATEST_VERSION,
    Route.ORPHANS,
    Route.EXCEPTIONS_LIST,
    Route.RUN_GET,
]
POLICY_ROUTES = [
    Route.EXCLUSIONS_LIST,
    Route.EXCLUSION_SHA_PUT,
    Route.EXCLUSION_SHA_DELETE,
    Route.EXCLUSION_PATH_PUT,
    Route.EXCLUSION_PATH_DELETE,
    Route.EXCEPTION_PUT,
    Route.EXCEPTION_DELETE,
    Route.EXCEPTIONS_IMPORT,
]


def _denied(caller: Caller, route: Route, facts: RequestFacts | None = None):
    with pytest.raises(LedgerProblem) as info:
        authorize(caller, route, facts)
    return info.value


def test_route_numbers_match_the_design_table() -> None:
    assert [r.value for r in Route] == list(range(1, 26))
    assert Route.BATCH == 4 and Route.RUN_GET == 25


@pytest.mark.parametrize("route", OPEN_ROUTES)
def test_open_routes_need_only_a_valid_key(route: Route) -> None:
    authorize(BARE, route)


@pytest.mark.parametrize("route", POLICY_ROUTES)
def test_policy_routes_need_the_policy_flag(route: Route) -> None:
    problem = _denied(COLLECTOR, route)
    assert problem.status == 403 and problem.type == "forbidden"
    authorize(POLICY_KEY, route)


# --- rota 2: fechar execução ------------------------------------------------------


def test_close_run_by_another_key_is_409() -> None:
    problem = _denied(COLLECTOR, Route.CLOSE_RUN, RequestFacts(run_key_id="bbbb0001"))
    assert problem.status == 409 and problem.type == "conflict"


def test_close_run_by_owner_or_of_provisional_run_is_allowed() -> None:
    authorize(COLLECTOR, Route.CLOSE_RUN, RequestFacts(run_key_id=COLLECTOR.key_id))
    authorize(COLLECTOR, Route.CLOSE_RUN, RequestFacts(run_key_id=None))


def test_record_denial_writes_an_audit_row(
    conn: sqlite3.Connection, clock: ManualClock
) -> None:
    factories.seed_key(conn, key_id="aaaa0001", name="coletor")
    with conn:
        auth.record_denial(
            conn,
            clock,
            COLLECTOR,
            action="run.close.denied",
            target_type="run",
            target_id="u1",
            details={"owner": "bbbb0001"},
        )
    row = conn.execute(
        "SELECT key_id, actor, declared, action, target_type, target_id, details,"
        " length(at) FROM audit"
    ).fetchone()
    assert row == (
        "aaaa0001",
        "coletor",
        None,
        "run.close.denied",
        "run",
        "u1",
        '{"owner": "bbbb0001"}',
        27,
    )


# --- rota 4: lote ---------------------------------------------------------------


def test_batch_with_source_outside_collect_list_is_403_listing_them() -> None:
    facts = RequestFacts(sources=["anac", "zeta", "alfa", "zeta"])
    problem = _denied(COLLECTOR, Route.BATCH, facts)
    assert problem.status == 403
    assert problem.detail is not None
    assert "alfa, zeta" in problem.detail
    assert problem.extra["sources"] == ["alfa", "zeta"]


def test_batch_within_the_collect_list_is_allowed() -> None:
    authorize(COLLECTOR, Route.BATCH, RequestFacts(sources=["anac", "ibge"]))


def test_batch_conversion_list_does_not_grant_collection() -> None:
    only_convert = Caller("aaaa0004", "conv", convert=frozenset({"x"}))
    assert _denied(only_convert, Route.BATCH, RequestFacts(sources=["x"])).status == 403


def test_batch_citing_a_run_of_another_key_is_409() -> None:
    facts = RequestFacts(sources=["anac"], cited_run_key_ids=[None, "bbbb0001"])
    assert _denied(COLLECTOR, Route.BATCH, facts).status == 409
    ok = RequestFacts(sources=["anac"], cited_run_key_ids=[None, COLLECTOR.key_id])
    authorize(COLLECTOR, Route.BATCH, ok)


def test_unknown_source_is_an_ordinary_name() -> None:
    assert (
        _denied(COLLECTOR, Route.BATCH, RequestFacts(sources=["unknown"])).status == 403
    )
    with_unknown = Caller("aaaa0005", "u", collect=frozenset({"unknown"}))
    authorize(with_unknown, Route.BATCH, RequestFacts(sources=["unknown"]))


# --- rotas 5 a 7: nomes de concessão -------------------------------------------


LEASE_ROUTES = [Route.LEASE_ACQUIRE, Route.LEASE_RENEW, Route.LEASE_RELEASE]


@pytest.mark.parametrize("route", LEASE_ROUTES)
@pytest.mark.parametrize(
    ("name", "allowed"),
    [
        ("ingest:stream:anac", True),
        ("ingest:stream:zeta", False),
        ("ingest:finalize:anac", True),
        ("ingest:finalize:zeta", False),
        ("ingest:stream:all", True),  # nome real do cliente
        ("ingest:finalize:all", True),
        ("ingest:stream:", False),
        ("lake:build:ibge", True),
        ("lake:build:anac", False),  # coleta não dá conversão
        ("lake:build:zeta", False),
        ("qualquer:outro:nome", True),
        ("sem-padrao", True),
        ("ingest:streamx", True),
    ],
)
def test_lease_name_rule(route: Route, name: str, allowed: bool) -> None:
    facts = RequestFacts(lease_name=name)
    if allowed:
        authorize(COLLECTOR, route, facts)
    else:
        assert _denied(COLLECTOR, route, facts).status == 403


@pytest.mark.parametrize("name", ["ingest:stream:all", "ingest:finalize:all"])
def test_all_lease_needs_a_non_empty_collect_list(name: str) -> None:
    problem = _denied(BARE, Route.LEASE_ACQUIRE, RequestFacts(lease_name=name))
    assert problem.status == 403 and problem.detail is not None
    assert "all" in problem.detail


def test_other_lease_names_pass_for_any_key() -> None:
    authorize(BARE, Route.LEASE_ACQUIRE, RequestFacts(lease_name="outro"))


def test_real_client_names_against_a_realistic_key() -> None:
    """Nomes que o cliente de hoje monta (desenho, seção 5.3)."""
    caller = Caller("aaaa0006", "host", collect=frozenset({"anac", "unknown"}))
    for name in ("ingest:stream:all", "ingest:finalize:anac", "ingest:stream:unknown"):
        authorize(caller, Route.LEASE_ACQUIRE, RequestFacts(lease_name=name))
    authorize(caller, Route.BATCH, RequestFacts(sources=["unknown", "anac"]))
