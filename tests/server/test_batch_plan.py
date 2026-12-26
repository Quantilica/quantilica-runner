"""Plano do lote (``POST batch/plan``) e consultas de apoio."""

from __future__ import annotations

import os
import random
import sqlite3
import uuid
from datetime import UTC, datetime

import pytest
from quantilica.core.ledger_contract import BatchItem, PlanResponse, versioned_path
from support import factories
from support.api import Api
from support.factories import sha_of
from support.seeds_batch import seed_overwritten_object, seed_unknown_object_path

from quantilica.runner.ledger import batch_plan, db
from quantilica.runner.ledger.batch_plan import Decisao, planejar

A = sha_of("a")
B = sha_of("b")
C = sha_of("c")


def _plan(conn: sqlite3.Connection, *pares: tuple[str, str]) -> list[Decisao]:
    return planejar(conn, list(pares))


def _seed_written(
    conn: sqlite3.Connection, path: str, sha: str, *, gdrive_path: str | None = None
) -> None:
    """Versão verificada que ESCREVEU ``sha`` em ``gdrive_path`` (padrão: o original)."""
    gp = gdrive_path or path
    factories.seed_artifact(
        conn, sha256=sha, gdrive_path=gp, gdrive_verified_at=factories.TS
    )
    factories.seed_version(
        conn, original_path=path, sha256=sha, verified=True, gdrive_path=gp
    )


# --- decisões ---------------------------------------------------------------------


def test_free_path_uploads_to_original(conn: sqlite3.Connection) -> None:
    [d] = _plan(conn, ("fonte/novo.csv", A))
    assert d == Decisao("upload", gdrive_path="fonte/novo.csv")


def test_skip_when_verified_pair_exists(conn: sqlite3.Connection) -> None:
    _seed_written(conn, "fonte/x.csv", A)
    [d] = _plan(conn, ("fonte/x.csv", A))
    assert d == Decisao("skip", reason="duplicate")


def test_skip_when_object_in_immutable_folder(conn: sqlite3.Connection) -> None:
    versioned = versioned_path("fonte/x.csv", A)
    _seed_written(conn, "fonte/x.csv", A, gdrive_path=versioned)
    [d] = _plan(conn, ("fonte/x.csv", A))
    assert d.action == "skip"


def test_alias_when_content_is_elsewhere(conn: sqlite3.Connection) -> None:
    _seed_written(conn, "fonte/velho.csv", A)
    [d] = _plan(conn, ("fonte/novo.csv", A))
    assert d == Decisao("alias", gdrive_path="fonte/velho.csv", reason="alias")


def test_alias_strips_leading_slash_of_artifact_path(conn: sqlite3.Connection) -> None:
    factories.seed_artifact(
        conn, sha256=A, gdrive_path="/fonte/velho.csv", gdrive_verified_at=factories.TS
    )
    factories.seed_version(
        conn,
        original_path="fonte/velho.csv",
        sha256=A,
        verified=True,
        gdrive_path="fonte/velho.csv",
    )
    [d] = _plan(conn, ("fonte/novo.csv", A))
    assert d.gdrive_path == "fonte/velho.csv"


def test_alias_ignored_when_artifact_not_verified(conn: sqlite3.Connection) -> None:
    factories.seed_artifact(conn, sha256=A, gdrive_path="fonte/velho.csv")
    [d] = _plan(conn, ("fonte/novo.csv", A))
    assert d.action == "upload"


def test_alias_dropped_when_object_was_overwritten(conn: sqlite3.Connection) -> None:
    first, _second = seed_overwritten_object(conn, original_path="fonte/dado.csv")
    [d] = _plan(conn, ("fonte/outro.csv", first))
    assert d == Decisao(
        "upload",
        gdrive_path="fonte/outro.csv",
    )


def test_alias_to_immutable_folder_is_always_valid(conn: sqlite3.Connection) -> None:
    versioned = versioned_path("fonte/x.csv", A)
    _seed_written(conn, "fonte/x.csv", A, gdrive_path=versioned)
    [d] = _plan(conn, ("fonte/y.csv", A))
    assert d == Decisao("alias", gdrive_path=versioned, reason="alias")


def test_path_occupied_by_other_content_diverts(conn: sqlite3.Connection) -> None:
    _seed_written(conn, "fonte/x.csv", A)
    [d] = _plan(conn, ("fonte/x.csv", B))
    assert d == Decisao(
        "upload",
        gdrive_path=versioned_path("fonte/x.csv", B),
        diverted=True,
        reason="path-occupied",
    )


def test_path_with_unknown_object_is_occupied(conn: sqlite3.Connection) -> None:
    seed_unknown_object_path(conn, original_path="fonte/c.csv", sha256=A)
    [d] = _plan(conn, ("fonte/c.csv", B))
    assert d.diverted
    assert d.reason == "path-occupied"
    assert d.gdrive_path == versioned_path("fonte/c.csv", B)


def test_second_content_of_same_path_in_same_plan_is_diverted(
    conn: sqlite3.Connection,
) -> None:
    first, second = _plan(conn, ("fonte/x.csv", A), ("fonte/x.csv", B))
    assert first == Decisao("upload", gdrive_path="fonte/x.csv")
    assert second.diverted
    assert second.reason == "path-occupied"
    assert second.gdrive_path == versioned_path("fonte/x.csv", B)


def test_same_pair_twice_in_plan_is_not_diverted(conn: sqlite3.Connection) -> None:
    first, second = _plan(conn, ("fonte/x.csv", A), ("fonte/x.csv", A))
    assert first == second == Decisao("upload", gdrive_path="fonte/x.csv")


def test_object_overwritten(conn: sqlite3.Connection) -> None:
    first, _second = seed_overwritten_object(conn, original_path="fonte/dado.csv")
    [d] = _plan(conn, ("fonte/dado.csv", first))
    assert d == Decisao(
        "upload",
        gdrive_path=versioned_path("fonte/dado.csv", first),
        diverted=True,
        reason="object-overwritten",
    )


def test_object_overwritten_current_owner_is_skipped(conn: sqlite3.Connection) -> None:
    _first, second = seed_overwritten_object(conn, original_path="fonte/dado.csv")
    [d] = _plan(conn, ("fonte/dado.csv", second))
    assert d.action == "skip"


def test_object_missing(conn: sqlite3.Connection) -> None:
    seed_unknown_object_path(conn, original_path="fonte/c.csv", sha256=A)
    [d] = _plan(conn, ("fonte/c.csv", A))
    assert d == Decisao(
        "upload",
        gdrive_path=versioned_path("fonte/c.csv", A),
        diverted=True,
        reason="object-missing",
    )


def test_empty_plan(conn: sqlite3.Connection) -> None:
    assert planejar(conn, []) == []


def test_unverified_version_does_not_count(conn: sqlite3.Connection) -> None:
    factories.seed_version(
        conn, original_path="fonte/x.csv", sha256=A, verified=False, gdrive_path=None
    )
    [d] = _plan(conn, ("fonte/x.csv", A))
    assert d == Decisao("upload", gdrive_path="fonte/x.csv")


def test_non_ascii_and_case_paths(conn: sqlite3.Connection) -> None:
    _seed_written(conn, "Fonte/Ação 1.csv", A)
    [lower, exact] = _plan(conn, ("fonte/ação 1.csv", A), ("Fonte/Ação 1.csv", A))
    assert lower.action == "alias"
    assert exact.action == "skip"


# --- consultas de apoio -------------------------------------------------------------


def test_row_number_matches_distinct_on_with_ties(conn: sqlite3.Connection) -> None:
    """Várias versões escritas no mesmo caminho físico: vale a de maior ``id``."""
    rng = random.Random(7)
    paths = [f"fonte/p{n}.csv" for n in range(6)]
    expected: dict[str, str] = {}
    for n in range(60):
        path = rng.choice(paths)
        sha = sha_of(f"c{rng.randrange(5)}")
        verified = rng.random() < 0.8
        outcome = rng.choice(["inserted", "inserted", "alias"])
        factories.seed_version(
            conn,
            original_path=f"fonte/origem{n}.csv",
            sha256=sha,
            verified=verified,
            outcome=outcome,
            gdrive_path=path if verified else None,
        )
        if verified and outcome == "inserted":
            expected[path] = sha
    got = batch_plan.ultimo_escrito_por_caminho(conn, [*paths, "fonte/nenhum.csv"])
    assert got == expected


def test_incertos(conn: sqlite3.Connection) -> None:
    seed_unknown_object_path(conn, original_path="fonte/a.csv", sha256=A)
    _seed_written(conn, "fonte/b.csv", B)
    assert batch_plan.caminhos_incertos(
        conn, ["fonte/a.csv", "fonte/b.csv", "fonte/c.csv"]
    ) == {"fonte/a.csv"}


def test_objeto_invalido_rules() -> None:
    assert batch_plan.objeto_invalido(None, A, {})
    assert batch_plan.objeto_invalido("f/x", A, {"f/x": B})
    assert batch_plan.objeto_invalido("f/x", A, {})
    assert not batch_plan.objeto_invalido("f/x", A, {"f/x": A})
    assert not batch_plan.objeto_invalido(versioned_path("f/x", A), A, {})


def test_alias_validos_rules() -> None:
    versioned = versioned_path("f/x", A)
    result = batch_plan._alias_validos(
        {A: versioned, B: "f/b", C: "f/c"}, {"f/b": B, "f/c": A}
    )
    assert result == {A: versioned, B: "f/b"}


# --- só lê ------------------------------------------------------------------------


def _data_version(path: str) -> int:
    other = sqlite3.connect(path)
    try:
        return other.execute("PRAGMA data_version").fetchone()[0]
    finally:
        other.close()


def _sizes(path: str) -> tuple[int, int]:
    wal = path + "-wal"
    return os.path.getsize(path), os.path.getsize(wal) if os.path.exists(wal) else 0


def test_plan_does_not_write(db_path: str) -> None:
    writer = db.connect(db_path)
    reader = db.connect(db_path)
    try:
        with db.write(writer):
            seed_overwritten_object(writer, original_path="fonte/dado.csv")
            seed_unknown_object_path(writer, original_path="fonte/c.csv", sha256=A)
            _seed_written(writer, "fonte/x.csv", B)
        before = (
            reader.total_changes,
            _data_version(db_path),
            _sizes(db_path),
        )
        with db.read(reader):
            planejar(
                reader,
                [
                    ("fonte/x.csv", B),
                    ("fonte/x.csv", C),
                    ("fonte/c.csv", A),
                    ("fonte/novo.csv", sha_of("n")),
                ],
            )
        after = (
            reader.total_changes,
            _data_version(db_path),
            _sizes(db_path),
        )
        assert before == after
    finally:
        reader.close()
        writer.close()


# --- a rota --------------------------------------------------------------------------


def test_route_plan_response(api: Api, db_path: str) -> None:
    conn = db.connect(db_path)
    try:
        with db.write(conn):
            _seed_written(conn, "fonte/x.csv", A)
    finally:
        conn.close()
    resp = api.post(
        "/batch/plan",
        {
            "items": [
                {"original_path": "fonte/x.csv", "sha256": A},
                {"original_path": "fonte/x.csv", "sha256": B.upper()},
                {"original_path": "fonte/novo.csv", "sha256": C},
            ]
        },
    )
    assert resp.status == 200
    PlanResponse.model_validate(resp.json)
    assert resp.json["results"] == [
        {
            "index": 0,
            "original_path": "fonte/x.csv",
            "sha256": A,
            "action": "skip",
            "gdrive_path": None,
            "diverted": False,
            "reason": "duplicate",
        },
        {
            "index": 1,
            "original_path": "fonte/x.csv",
            "sha256": B,
            "action": "upload",
            "gdrive_path": versioned_path("fonte/x.csv", B),
            "diverted": True,
            "reason": "path-occupied",
        },
        {
            "index": 2,
            "original_path": "fonte/novo.csv",
            "sha256": C,
            "action": "upload",
            "gdrive_path": "fonte/novo.csv",
            "diverted": False,
            "reason": None,
        },
    ]


def test_route_open_to_any_valid_key(server, key_b: str) -> None:
    resp = Api(server, key_b).post(
        "/batch/plan",
        {"items": [{"original_path": "outra/x.csv", "sha256": A}]},
    )
    assert resp.status == 200


def test_route_requires_credential(api: Api) -> None:
    body = {"items": [{"original_path": "f/x.csv", "sha256": A}]}
    assert api.post("/batch/plan", body, key=None).status == 401


def test_route_shape_errors(api: Api) -> None:
    assert api.post("/batch/plan", {"itens": []}).status == 400
    assert api.post("/batch/plan", {"items": []}).status == 400
    assert api.post("/batch/plan", raw=b"{").status == 400


def test_route_invalid_item_is_422_with_index(api: Api) -> None:
    resp = api.post(
        "/batch/plan",
        {
            "items": [
                {"original_path": "f/x.csv", "sha256": A},
                {"original_path": "/f/x.csv", "sha256": "zz"},
            ]
        },
    )
    assert resp.status == 422
    assert resp.problem_type == "validation-error"
    assert {e["index"] for e in resp.json["errors"]} == {1}


def test_route_batch_too_large_is_413(api: Api) -> None:
    limit = api.server.limits.batch_max_items
    items = [{"original_path": f"f/{n}.csv", "sha256": A} for n in range(limit + 1)]
    resp = api.post("/batch/plan", {"items": items})
    assert resp.status == 413
    assert resp.problem_type == "batch-too-large"
    assert resp.json["limit"] == limit


def test_route_body_too_large_is_413(api: Api) -> None:
    limit = api.server.limits.batch_max_payload_bytes
    resp = api.post("/batch/plan", raw=b" " * (limit + 1))
    assert resp.status == 413
    assert resp.problem_type == "payload-too-large"


def test_route_does_not_change_the_file(api: Api, db_path: str) -> None:
    before = _data_version(db_path)
    api.post("/batch/plan", {"items": [{"original_path": "f/x.csv", "sha256": A}]})
    assert _data_version(db_path) == before


# --- apoio à gravação ------------------------------------------------------------------


def _item(
    *,
    run_uid: str | None,
    observed: datetime,
    source: str = "fonte-a",
    event_id: str | None = None,
) -> BatchItem:
    return BatchItem.model_validate(
        {
            "event_id": event_id or str(uuid.uuid4()),
            "observed_at": observed.isoformat(),
            "run_uid": run_uid,
            "source_id": source,
            "original_path": f"{source}/{uuid.uuid4().hex}.csv",
            "sha256": sha_of(str(uuid.uuid4())),
            "size_bytes": 1,
        }
    )


def test_resolve_runs_creates_provisional_with_key(
    conn: sqlite3.Connection,
) -> None:
    key = factories.seed_key(conn)
    known_uid = str(uuid.uuid4())
    known_id = factories.seed_run(conn, run_uid=known_uid)
    new_uid = str(uuid.uuid4())
    early = datetime(2026, 1, 1, 8, tzinfo=UTC)
    late = datetime(2026, 1, 1, 9, tzinfo=UTC)
    items = [
        _item(run_uid=new_uid, observed=late, source="fonte-b"),
        _item(run_uid=new_uid, observed=early, source="fonte-c"),
        _item(run_uid=known_uid, observed=late),
        _item(run_uid=None, observed=late),
    ]
    now = factories.TS
    with db.write(conn):
        resolved = batch_plan._resolver_execucoes(conn, items, now, key)
    assert set(resolved) == {known_uid, new_uid}
    assert resolved[known_uid] == known_id
    row = conn.execute(
        "SELECT fetcher, command, started_at, status, details, received_at, key_id"
        " FROM fetch_run WHERE run_uid = ?",
        (new_uid,),
    ).fetchone()
    assert row[0] == "fonte-b"  # o primeiro item que citou a execução
    assert row[1] == "(aberta pelo lote)"
    assert row[2] == "2026-01-01T08:00:00.000000Z"
    assert (row[3], row[5], row[6]) == ("running", now, key)
    assert row[4] == '{"auto": true}'
    # repetir não duplica nem altera
    with db.write(conn):
        again = batch_plan._resolver_execucoes(conn, items, now, key)
    assert again == resolved
    count = conn.execute("SELECT count(*) FROM fetch_run").fetchone()[0]
    assert count == 2


def test_resolve_runs_without_run_uid(conn: sqlite3.Connection) -> None:
    items = [_item(run_uid=None, observed=datetime(2026, 1, 1, tzinfo=UTC))]
    with db.write(conn):
        assert batch_plan._resolver_execucoes(conn, items, factories.TS, None) == {}


def test_redeliveries(conn: sqlite3.Connection) -> None:
    event = str(uuid.uuid4())
    other = str(uuid.uuid4())
    vid = factories.seed_version(
        conn,
        event_id=event,
        original_path="fonte/x.csv",
        sha256=A,
        verified=True,
        gdrive_path="fonte/x.csv",
    )
    pending = factories.seed_version(
        conn,
        event_id=other,
        original_path="fonte/y.csv",
        sha256=B,
        verified=False,
        outcome="alias",
    )
    found = batch_plan._reentregas(conn, [uuid.UUID(event), other, str(uuid.uuid4())])
    assert found == {
        event: {
            "version_id": vid,
            "outcome": "inserted",
            "original_path": "fonte/x.csv",
            "sha256": A,
            "verified": True,
            "gdrive_path": "fonte/x.csv",
        },
        other: {
            "version_id": pending,
            "outcome": "alias",
            "original_path": "fonte/y.csv",
            "sha256": B,
            "verified": False,
            "gdrive_path": None,
        },
    }
    assert batch_plan._reentregas(conn, []) == {}


@pytest.mark.parametrize("count", [1, 300])
def test_large_plans_use_one_query_shape(conn: sqlite3.Connection, count: int) -> None:
    pares = [(f"fonte/{n}.csv", sha_of(str(n))) for n in range(count)]
    decisions = planejar(conn, pares)
    assert len(decisions) == count
    assert all(d.action == "upload" and not d.diverted for d in decisions)
