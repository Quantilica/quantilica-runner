"""Gravação do lote (``POST batch``)."""

from __future__ import annotations

import sqlite3
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from quantilica.core.ledger_contract import BatchResponse, Limits, versioned_path
from support import factories
from support.api import Api
from support.factories import sha_of
from support.seeds_batch import seed_overwritten_object, seed_unknown_object_path

from quantilica.runner.ledger import batch, batch_plan, db
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import LedgerServer

A = sha_of("a")
B = sha_of("b")
C = sha_of("c")
EARLY = datetime(2026, 5, 1, tzinfo=UTC)
LATE = datetime(2026, 5, 2, tzinfo=UTC)


def _it(
    path: str = "fonte-a/x.csv",
    sha: str = A,
    *,
    observed: datetime = EARLY,
    verified: bool = False,
    gdrive_path: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    item: dict[str, Any] = {
        "event_id": str(uuid.uuid4()),
        "observed_at": observed.isoformat(),
        "source_id": path.split("/", 1)[0],
        "original_path": path,
        "sha256": sha,
        "size_bytes": 7,
        **extra,
    }
    if verified:
        item["verified"] = True
        item["gdrive_path"] = gdrive_path or path
    return item


def _send(api: Api, *items: dict[str, Any]):
    return api.post("/batch", {"items": list(items)})


def _ok(api: Api, *items: dict[str, Any]) -> dict[str, Any]:
    resp = _send(api, *items)
    assert resp.status == 200, resp.raw
    BatchResponse.model_validate(resp.json)
    return resp.json


def _rows(db_path: str, sql: str, *args: Any) -> list[tuple[Any, ...]]:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(sql, args).fetchall()
    finally:
        conn.close()


def _count(db_path: str, table: str) -> int:
    return _rows(db_path, f"SELECT count(*) FROM {table}")[0][0]


# --- inserção ---------------------------------------------------------------------


def test_unverified_item_is_inserted_pending(api: Api, db_path: str) -> None:
    body = _ok(api, _it(url="http://x/y", etag='"e"', dataset_id="d"))
    [r] = body["results"]
    assert r["outcome"] == "inserted"
    assert (r["verified"], r["gdrive_path"], r["object_ok"]) == (False, None, True)
    assert (r["replayed"], r["healed"], r["reobserved"], r["repaired"]) == (False,) * 4
    assert r["warnings"] == [] and r["diverted_to"] is None
    assert body["counts"]["inserted"] == 1
    [row] = _rows(
        db_path,
        "SELECT id, verified, gdrive_path, key_id, created_at, observed_at, url, etag,"
        " dataset_id FROM file_version",
    )
    assert r["version_id"] == row[0]
    assert row[1:4][0] == 0 and row[2] is None and row[3] is not None
    assert row[4] == "2026-01-01T00:00:00.000000Z"
    assert row[5] == "2026-05-01T00:00:00.000000Z"
    assert row[6:] == ("http://x/y", '"e"', "d")
    art = _rows(
        db_path,
        "SELECT size_bytes, ext, ref_count, gdrive_path, gdrive_verified_at,"
        " first_seen_at FROM artifact",
    )
    assert art == [(7, "csv", 1, None, None, "2026-01-01T00:00:00.000000Z")]


def test_verified_upload_records_the_object(api: Api, db_path: str) -> None:
    [r] = _ok(api, _it(verified=True))["results"]
    assert (r["outcome"], r["verified"], r["gdrive_path"]) == (
        "inserted",
        True,
        "fonte-a/x.csv",
    )
    assert r["diverted_to"] is None
    assert _rows(db_path, "SELECT gdrive_path, gdrive_verified_at FROM artifact") == [
        ("fonte-a/x.csv", "2026-01-01T00:00:00.000000Z")
    ]


def test_verified_upload_to_the_immutable_path_is_diverted(
    api: Api, db_path: str
) -> None:
    dest = versioned_path("fonte-a/x.csv", A)
    [r] = _ok(api, _it(verified=True, gdrive_path=dest))["results"]
    assert r["gdrive_path"] == r["diverted_to"] == dest


def test_ext_comes_from_the_item_or_the_path(api: Api, db_path: str) -> None:
    _ok(
        api,
        _it("fonte-a/a.tar.gz", A),
        _it("fonte-a/b", B),
        _it("fonte-a/c.csv", C, ext=".zip"),
    )
    got = dict(_rows(db_path, "SELECT sha256, ext FROM artifact"))
    assert got == {A: "gz", B: None, C: "zip"}


def test_manifest_fingerprint_and_source_meta_go_to_the_artifact(
    api: Api, db_path: str
) -> None:
    _ok(
        api,
        _it(manifest={"fingerprint": {"k": 1}, "source_meta": {"s": "é"}}),
        _it("fonte-a/y.csv", B, fingerprint={"f": 2}, source_meta={"m": 3}),
    )
    got = {
        sha: (fp, sm)
        for sha, fp, sm in _rows(
            db_path, "SELECT sha256, fingerprint, source_meta FROM artifact"
        )
    }
    assert got[A] == ('{"k": 1}', '{"s": "é"}')
    assert got[B] == ('{"f": 2}', '{"m": 3}')


def test_dates_are_stored_in_the_fixed_width_format(api: Api, db_path: str) -> None:
    when = "2026-04-01T10:00:00.5+03:00"
    _ok(api, _it(last_modified=when, source_modified_at=when, modified_source="header"))
    [row] = _rows(db_path, "SELECT last_modified, source_modified_at FROM file_version")
    assert row == ("2026-04-01T07:00:00.500000Z",) * 2


def test_artifact_ref_count_counts_versions_of_the_same_content(
    api: Api, db_path: str
) -> None:
    body = _ok(api, _it("fonte-a/1.csv", A), _it("fonte-a/2.csv", A))
    assert [r["outcome"] for r in body["results"]] == ["inserted", "inserted"]
    assert _rows(db_path, "SELECT ref_count FROM artifact") == [(2,)]


def test_results_keep_the_order_of_the_items(api: Api) -> None:
    items = [_it(f"fonte-a/{n}.csv", sha_of(str(n))) for n in range(5, 0, -1)]
    body = _ok(api, *items)
    assert [r["index"] for r in body["results"]] == list(range(5))
    assert [r["original_path"] for r in body["results"]] == [
        i["original_path"] for i in items
    ]


# --- duplicado, cura e reobservação -----------------------------------------------------


def test_duplicate_does_not_write_a_version_and_renews_the_artifact(
    api: Api, db_path: str, clock: ManualClock
) -> None:
    first = _ok(api, _it(verified=True))["results"][0]
    clock.advance(hours=1)
    body = _ok(api, _it(verified=True))
    [r] = body["results"]
    assert r["outcome"] == "duplicate"
    assert (r["verified"], r["version_id"], r["gdrive_path"]) == (
        True,
        first["version_id"],
        "fonte-a/x.csv",
    )
    assert body["counts"]["duplicate"] == 1
    assert _count(db_path, "file_version") == 1
    assert _rows(db_path, "SELECT ref_count, last_seen_at FROM artifact") == [
        (1, "2026-01-01T01:00:00.000000Z")
    ]


def test_duplicate_heals_only_what_was_empty(api: Api, db_path: str) -> None:
    _ok(api, _it(verified=True, etag='"velho"', content_type="text/csv"))
    [r] = _ok(
        api,
        _it(
            verified=True,
            etag='"novo"',
            content_type="outro",
            content_length=9,
            requested_url="http://x",
            last_modified="2026-04-01T00:00:00Z",
            source_modified_at="2026-04-02T00:00:00Z",
            modified_source="header",
            server_date="2026-04-03T00:00:00Z",
        ),
    )["results"]
    assert r["healed"] is True
    [row] = _rows(
        db_path,
        "SELECT etag, content_type, content_length, requested_url, last_modified,"
        " source_modified_at, modified_source, server_date FROM file_version",
    )
    assert row == (
        '"velho"',
        "text/csv",
        9,
        "http://x",
        "2026-04-01T00:00:00.000000Z",
        "2026-04-02T00:00:00.000000Z",
        "header",
        "2026-04-03T00:00:00.000000Z",
    )
    again = _ok(api, _it(verified=True, etag='"z"', content_length=1))["results"][0]
    assert again["healed"] is False


def test_modified_source_only_follows_an_empty_source_modified_at(
    api: Api, db_path: str
) -> None:
    _ok(
        api,
        _it(
            verified=True,
            source_modified_at="2026-04-02T00:00:00Z",
            modified_source="header",
        ),
    )
    _ok(
        api,
        _it(
            verified=True,
            source_modified_at="2026-04-09T00:00:00Z",
            modified_source="list",
        ),
    )
    assert _rows(
        db_path, "SELECT source_modified_at, modified_source FROM file_version"
    ) == [("2026-04-02T00:00:00.000000Z", "header")]


def test_modified_source_is_not_filled_when_the_date_already_exists(
    api: Api, db_path: str
) -> None:
    """Data já gravada e origem vazia: a cura NÃO preenche a origem (só acompanha
    uma data que estava vazia)."""
    _ok(api, _it(verified=True, source_modified_at="2026-04-02T00:00:00Z"))
    [r] = _ok(
        api,
        _it(
            verified=True,
            source_modified_at="2026-04-09T00:00:00Z",
            modified_source="list",
            etag='"e"',
        ),
    )["results"]
    assert r["healed"] is True
    assert _rows(
        db_path, "SELECT source_modified_at, modified_source FROM file_version"
    ) == [("2026-04-02T00:00:00.000000Z", None)]


def test_versions_are_written_in_path_sha_event_order(api: Api, db_path: str) -> None:
    """Os ``id`` seguem a ordem (caminho, sha256, event_id), não a dos itens: com o
    mesmo ``observed_at`` a vigente é a de maior ``id``, igual nos dois servidores."""
    high, low = "f" * 64, "0" * 63 + "1"
    _ok(
        api,
        _it("fonte-a/o.csv", high, verified=True),
        _it(
            "fonte-a/o.csv",
            low,
            verified=True,
            gdrive_path=versioned_path("fonte-a/o.csv", low),
        ),
    )
    assert [
        r[0] for r in _rows(db_path, "SELECT sha256 FROM file_version ORDER BY id")
    ] == [
        low,
        high,
    ]


def test_reobservation_a_b_a(api: Api, db_path: str) -> None:
    ra = _ok(api, _it(sha=A, observed=EARLY, verified=True))["results"][0]
    _ok(
        api,
        _it(
            sha=B,
            observed=EARLY + timedelta(hours=1),
            verified=True,
            gdrive_path=versioned_path("fonte-a/x.csv", B),
        ),
    )
    body = _ok(api, _it(sha=A, observed=LATE, verified=True))
    [r] = body["results"]
    assert (r["outcome"], r["reobserved"], r["version_id"]) == (
        "duplicate",
        True,
        ra["version_id"],
    )
    assert body["counts"]["reobserved"] == 1
    [row] = _rows(
        db_path,
        "SELECT observed_at, reobserved_at, reobserved_seq FROM file_version"
        " WHERE sha256 = ?",
        A,
    )
    assert row == (
        "2026-05-02T00:00:00.000000Z",
        "2026-01-01T00:00:00.000000Z",
        1,
    )
    assert _rows(db_path, "SELECT value FROM meta WHERE key = 'reobserved_seq'") == [
        ("1",)
    ]


def test_reobservation_counter_grows_and_latest_is_untouched(
    api: Api, db_path: str
) -> None:
    _ok(
        api,
        _it("fonte-a/p.csv", A, observed=EARLY, verified=True),
        _it("fonte-a/q.csv", A, observed=EARLY, verified=True),
    )
    dest = versioned_path
    _ok(
        api,
        _it(
            "fonte-a/p.csv",
            B,
            observed=EARLY + timedelta(hours=1),
            verified=True,
            gdrive_path=dest("fonte-a/p.csv", B),
        ),
        _it(
            "fonte-a/q.csv",
            B,
            observed=EARLY + timedelta(hours=1),
            verified=True,
            gdrive_path=dest("fonte-a/q.csv", B),
        ),
    )
    # a mais nova do caminho não é tocada
    [none] = _ok(
        api,
        _it(
            "fonte-a/p.csv",
            B,
            observed=LATE,
            verified=True,
            gdrive_path=dest("fonte-a/p.csv", B),
        ),
    )["results"]
    assert none["reobserved"] is False
    body = _ok(
        api,
        _it("fonte-a/p.csv", A, observed=LATE, verified=True),
        _it("fonte-a/q.csv", A, observed=LATE, verified=True),
    )
    assert [r["reobserved"] for r in body["results"]] == [True, True]
    seqs = _rows(
        db_path,
        "SELECT reobserved_seq FROM file_version WHERE reobserved_seq IS NOT NULL"
        " ORDER BY reobserved_seq",
    )
    assert seqs == [(1,), (2,)]


def test_reobservation_never_lowers_observed_at(api: Api, db_path: str) -> None:
    _ok(api, _it(sha=A, observed=LATE, verified=True))
    _ok(
        api,
        _it(
            sha=B,
            observed=LATE + timedelta(hours=1),
            verified=True,
            gdrive_path=versioned_path("fonte-a/x.csv", B),
        ),
    )
    [r] = _ok(api, _it(sha=A, observed=EARLY, verified=True))["results"]
    assert r["reobserved"] is False


def test_duplicates_of_one_pair_in_a_batch_are_merged(api: Api, db_path: str) -> None:
    _ok(api, _it(verified=True))
    body = _ok(
        api,
        _it(verified=True, etag='"a"'),
        _it(verified=True, content_type="text/csv", observed=LATE),
    )
    assert [r["healed"] for r in body["results"]] == [True, True]
    assert _rows(db_path, "SELECT etag, content_type FROM file_version") == [
        ('"a"', "text/csv")
    ]


# --- event_id -----------------------------------------------------------------------


def test_redelivery_returns_the_first_result(api: Api, db_path: str) -> None:
    item = _it(verified=True)
    first = _ok(api, item)["results"][0]
    body = _ok(api, item)
    [r] = body["results"]
    assert r["replayed"] is True
    assert r["outcome"] == "inserted" and r["version_id"] == first["version_id"]
    assert r["gdrive_path"] == "fonte-a/x.csv" and r["warnings"] == []
    assert body["counts"]["replayed"] == 1 and body["counts"]["inserted"] == 1
    assert _count(db_path, "file_version") == 1
    assert _rows(db_path, "SELECT ref_count FROM artifact") == [(1,)]


def test_redelivery_of_an_unverified_version_has_no_path(api: Api) -> None:
    item = _it()
    _ok(api, item)
    [r] = _ok(api, item)["results"]
    assert (r["replayed"], r["verified"], r["gdrive_path"]) == (True, False, None)


def test_event_id_reused_for_other_content_warns_and_does_not_write(
    api: Api, db_path: str
) -> None:
    item = _it(verified=True)
    first = _ok(api, item)["results"][0]
    other = {**_it("fonte-a/y.csv", B, verified=True), "event_id": item["event_id"]}
    [r] = _ok(api, other)["results"]
    assert r["replayed"] is True and r["version_id"] == first["version_id"]
    assert "event_id já usado" in r["warnings"][0]
    assert _count(db_path, "file_version") == 1
    assert _count(db_path, "artifact") == 1


def test_event_id_repeated_in_the_batch_is_422(api: Api, db_path: str) -> None:
    one = _it()
    two = {**_it("fonte-a/y.csv", B), "event_id": one["event_id"]}
    resp = _send(api, one, two)
    assert resp.status == 422
    assert resp.json["errors"] == [
        {"index": 1, "field": "event_id", "message": "repetido no lote"}
    ]
    assert resp.json["title"] == "Dados inválidos"
    assert _count(db_path, "file_version") == 0


# --- alias ------------------------------------------------------------------------------


def test_alias_of_content_already_in_the_store(api: Api, db_path: str) -> None:
    _ok(api, _it("fonte-a/velho.csv", A, verified=True))
    body = _ok(api, _it("fonte-a/novo.csv", A))
    [r] = body["results"]
    assert (r["outcome"], r["verified"], r["gdrive_path"]) == (
        "alias",
        True,
        "fonte-a/velho.csv",
    )
    assert body["counts"]["alias"] == 1
    row = _rows(
        db_path,
        "SELECT verified, outcome, gdrive_path FROM file_version"
        " WHERE original_path = 'fonte-a/novo.csv'",
    )
    assert row == [(1, "alias", "fonte-a/velho.csv")]
    assert _rows(db_path, "SELECT ref_count FROM artifact") == [(2,)]


def test_alias_is_not_valid_when_the_object_was_overwritten(
    api: Api, db_path: str
) -> None:
    conn = sqlite3.connect(db_path, isolation_level=None)
    first, _second = seed_overwritten_object(conn, original_path="fonte-a/dado.csv")
    conn.close()
    [r] = _ok(api, _it("fonte-a/outro.csv", first))["results"]
    assert (r["outcome"], r["verified"], r["gdrive_path"]) == ("inserted", False, None)


def test_alias_of_an_upload_earlier_in_the_same_batch(api: Api, db_path: str) -> None:
    body = _ok(
        api,
        _it("fonte-a/um.csv", A, verified=True),
        _it("fonte-a/dois.csv", A),
    )
    assert [r["outcome"] for r in body["results"]] == ["inserted", "alias"]
    assert body["results"][1]["gdrive_path"] == "fonte-a/um.csv"


# --- objeto sobrescrito e reparo ----------------------------------------------------------


def _overwritten(db_path: str) -> tuple[str, str]:
    conn = sqlite3.connect(db_path, isolation_level=None)
    try:
        return seed_overwritten_object(conn, original_path="fonte-a/dado.csv")
    finally:
        conn.close()


def test_duplicate_of_an_overwritten_object_is_not_confirmed(
    api: Api, db_path: str
) -> None:
    first, _ = _overwritten(db_path)
    [r] = _ok(api, _it("fonte-a/dado.csv", first))["results"]
    assert r["outcome"] == "duplicate"
    assert (r["verified"], r["object_ok"], r["gdrive_path"]) == (False, False, None)
    assert r["warnings"] == [
        "o objeto desta versão no Drive foi sobrescrito (ou o caminho é "
        "desconhecido): peça o destino em POST batch/plan, suba e reenvie com "
        "verified=true"
    ]


def test_reupload_repairs_the_overwritten_object(api: Api, db_path: str) -> None:
    first, _ = _overwritten(db_path)
    dest = versioned_path("fonte-a/dado.csv", first)
    body = _ok(api, _it("fonte-a/dado.csv", first, verified=True, gdrive_path=dest))
    [r] = body["results"]
    assert (r["outcome"], r["repaired"], r["gdrive_path"]) == ("duplicate", True, dest)
    assert r["diverted_to"] == dest and body["counts"]["repaired"] == 1
    assert _rows(
        db_path,
        "SELECT gdrive_path, outcome FROM file_version WHERE sha256 = ?",
        first,
    ) == [(dest, "inserted")]
    assert _rows(
        db_path, "SELECT gdrive_path FROM artifact WHERE sha256 = ?", first
    ) == [(dest,)]
    # depois do reparo o par volta a ser confirmado
    again = _ok(api, _it("fonte-a/dado.csv", first))["results"][0]
    assert (again["verified"], again["object_ok"]) == (True, True)


def test_reupload_over_a_path_with_other_content_is_422(api: Api, db_path: str) -> None:
    first, _ = _overwritten(db_path)
    resp = _send(api, _it("fonte-a/dado.csv", first, verified=True))
    assert resp.status == 422
    assert resp.json["errors"][0]["field"] == "gdrive_path"
    assert "POST batch/plan" in resp.json["detail"]


def test_missing_object_path_is_repaired_on_reupload(api: Api, db_path: str) -> None:
    conn = sqlite3.connect(db_path, isolation_level=None)
    sha = seed_unknown_object_path(conn, original_path="fonte-a/c.csv")
    conn.close()
    [r] = _ok(api, _it("fonte-a/c.csv", sha))["results"]
    assert (r["verified"], r["object_ok"]) == (False, False)
    dest = versioned_path("fonte-a/c.csv", sha)
    [r] = _ok(api, _it("fonte-a/c.csv", sha, verified=True, gdrive_path=dest))[
        "results"
    ]
    assert r["repaired"] is True


# --- recusas ------------------------------------------------------------------------------


def test_verified_without_gdrive_path_is_422(api: Api, db_path: str) -> None:
    item = _it()
    item["verified"] = True
    resp = _send(api, item)
    assert resp.status == 422 and resp.json["errors"][0]["index"] == 0
    assert _count(db_path, "file_version") == 0


def test_gdrive_path_outside_the_allowed_pair_is_422(api: Api) -> None:
    resp = _send(api, _it(verified=True, gdrive_path="fonte-a/outro.csv"))
    assert resp.status == 422
    assert "imutável" in resp.json["detail"]


def test_upload_to_a_path_owned_by_other_content_is_422(api: Api, db_path: str) -> None:
    _ok(api, _it("fonte-a/x.csv", A, verified=True))
    resp = _send(api, _it("fonte-a/x.csv", B, verified=True))
    assert resp.status == 422 and "já guarda outro conteúdo" in resp.json["detail"]


def test_two_contents_to_one_path_in_the_same_batch_is_422(api: Api) -> None:
    resp = _send(
        api,
        _it("fonte-a/x.csv", A, verified=True),
        _it("fonte-a/x.csv", B, verified=True),
    )
    assert resp.status == 422 and resp.json["errors"][0]["index"] == 1


def test_upload_to_an_uncertain_path_is_422(api: Api, db_path: str) -> None:
    conn = sqlite3.connect(db_path, isolation_level=None)
    seed_unknown_object_path(conn, original_path="fonte-a/c.csv")
    conn.close()
    resp = _send(api, _it("fonte-a/c.csv", B, verified=True))
    assert resp.status == 422


def test_batch_is_atomic(api: Api, db_path: str) -> None:
    good = [
        _it(f"fonte-a/{n}.csv", sha_of(str(n)), run_uid=str(uuid.uuid4()))
        for n in range(6)
    ]
    bad = _it("fonte-a/x.csv", A, verified=True)
    _ok(api, bad)
    before = (_count(db_path, "file_version"), _count(db_path, "artifact"))
    clash = _it("fonte-a/x.csv", B, verified=True)
    resp = _send(api, *good, clash)
    assert resp.status == 422 and resp.json["errors"][0]["index"] == 6
    assert (_count(db_path, "file_version"), _count(db_path, "artifact")) == before
    assert _count(db_path, "fetch_run") == 0


def test_invalid_item_422_names_the_index_and_writes_nothing(
    api: Api, db_path: str
) -> None:
    items = [_it(), {**_it("fonte-a/y.csv", B), "sha256": "xyz"}]
    resp = _send(api, *items)
    assert resp.status == 422
    assert resp.json["errors"][0]["index"] == 1
    assert _count(db_path, "file_version") == 0


@pytest.mark.parametrize(
    "field", ["url", "original_path", "etag"], ids=["url", "path", "etag"]
)
def test_nul_in_text_is_422(api: Api, db_path: str, field: str) -> None:
    item = _it()
    item[field] = "a\x00b"
    resp = _send(api, item)
    assert resp.status == 422
    assert _count(db_path, "file_version") == 0


def test_lone_surrogate_in_a_manifest_is_422(api: Api, db_path: str) -> None:
    raw = (
        b'{"items": [{"event_id": "%s", "observed_at": "2026-05-01T00:00:00Z",'
        b' "source_id": "fonte-a", "original_path": "fonte-a/x.csv", "sha256": "%s",'
        b' "size_bytes": 1, "manifest": {"k": "\\ud800"}}]}'
        % (str(uuid.uuid4()).encode(), A.encode())
    )
    resp = api.call("POST", "/batch", raw=raw)
    assert resp.status == 422
    assert _count(db_path, "file_version") == 0


def test_shape_errors_are_400(api: Api) -> None:
    assert api.post("/batch", {"outro": []}).status == 400
    assert api.post("/batch", {"items": []}).status == 400
    assert api.call("POST", "/batch", raw=b"{").status == 400


def test_too_many_items_is_413(server: LedgerServer, key_a: str) -> None:
    api = Api(server, key_a)
    items = [_it(f"fonte-a/{n}.csv", sha_of(str(n))) for n in range(201)]
    resp = _send(api, *items)
    assert resp.status == 413
    assert (resp.problem_type, resp.json["limit"]) == ("batch-too-large", 200)


def test_501_items_is_413_even_with_forged_limits(db_path: str, key_a: str) -> None:
    limits = Limits()
    object.__setattr__(limits, "batch_max_items", 900)
    api = Api(LedgerServer(db_path, limits=limits), key_a)
    items = [_it(f"fonte-a/{n}.csv", sha_of(str(n))) for n in range(501)]
    resp = _send(api, *items)
    assert resp.status == 413
    assert (resp.problem_type, resp.json["limit"]) == ("batch-too-large", 500)
    assert _count(db_path, "file_version") == 0


def test_500_items_are_accepted(db_path: str, key_a: str) -> None:
    api = Api(LedgerServer(db_path, limits=Limits(batch_max_items=500)), key_a)
    items = [_it(f"fonte-a/{n}.csv", sha_of(str(n))) for n in range(500)]
    assert _ok(api, *items)["counts"]["inserted"] == 500
    assert _count(db_path, "file_version") == 500


def test_body_too_large_is_413(db_path: str, key_a: str) -> None:
    server = LedgerServer(db_path, limits=Limits(batch_max_payload_bytes=300))
    resp = _send(Api(server, key_a), _it(url="x" * 400))
    assert resp.status == 413 and resp.problem_type == "payload-too-large"


# --- chave, fontes e execuções -----------------------------------------------------------


def test_source_outside_the_collect_list_is_403_and_writes_nothing(
    api: Api, db_path: str
) -> None:
    resp = _send(api, _it("fonte-a/x.csv"), _it("fonte-z/y.csv", B))
    assert resp.status == 403 and resp.problem_type == "forbidden"
    assert "fonte-z" in resp.json["detail"]
    assert _count(db_path, "file_version") == 0 and _count(db_path, "fetch_run") == 0


def test_requires_a_credential(api: Api) -> None:
    assert api.post("/batch", {"items": [_it()]}, key=None).status == 401


def test_unknown_run_becomes_provisional_with_the_key_of_the_batch(
    api: Api, db_path: str
) -> None:
    uid = str(uuid.uuid4())
    [r] = _ok(api, _it(run_uid=uid))["results"]
    [row] = _rows(
        db_path,
        "SELECT id, fetcher, command, details, key_id, started_at FROM fetch_run",
    )
    assert row[1:4] == ("fonte-a", "(aberta pelo lote)", '{"auto": true}')
    assert row[4] is not None and row[5] == "2026-05-01T00:00:00.000000Z"
    assert _rows(db_path, "SELECT run_id FROM file_version") == [(row[0],)]
    assert r["version_id"] is not None


def test_provisional_run_is_completed_by_open_run(api: Api, db_path: str) -> None:
    uid = str(uuid.uuid4())
    _ok(api, _it(run_uid=uid))
    resp = api.post("/runs", {"run_uid": uid, "fetcher": "f", "command": "c"})
    assert resp.status == 200 and resp.json["data"]["command"] == "c"
    assert _rows(db_path, "SELECT run_id FROM file_version")[0][0] is not None


def test_run_of_another_key_is_409(
    server: LedgerServer, api: Api, key_b: str, db_path: str
) -> None:
    uid = str(uuid.uuid4())
    assert (
        api.post("/runs", {"run_uid": uid, "fetcher": "f", "command": "c"}).status
        == 201
    )
    other = Api(server, key_b)
    resp = _send(other, _it("fonte-b/x.csv", run_uid=uid))
    assert resp.status == 409 and resp.problem_type == "conflict"
    assert _count(db_path, "file_version") == 0
    # a execução provisória criada por um lote também tem dono
    uid2 = str(uuid.uuid4())
    _ok(api, _it(run_uid=uid2))
    assert _send(other, _it("fonte-b/y.csv", B, run_uid=uid2)).status == 409
    # a própria chave segue podendo citar
    assert _send(api, _it("fonte-a/z.csv", C, run_uid=uid2)).status == 200


def test_run_without_owner_can_be_cited(api: Api, db_path: str) -> None:
    uid = str(uuid.uuid4())
    conn = sqlite3.connect(db_path, isolation_level=None)
    factories.seed_run(conn, run_uid=uid)
    conn.close()
    assert _send(api, _it(run_uid=uid)).status == 200


def test_the_key_is_stored_on_the_version(
    server: LedgerServer, db_path: str, key_b: str
) -> None:
    _ok(Api(server, key_b), _it("fonte-b/x.csv", B))
    name = _rows(
        db_path,
        "SELECT hk.name FROM file_version fv JOIN host_key hk ON hk.id = fv.key_id",
    )
    assert name == [("host-b",)]


# --- relógio, corrida perdida e chave reconferida ------------------------------------------


def test_clock_is_read_after_the_lock(
    db_path: str, key_a: str, clock: ManualClock
) -> None:
    server = LedgerServer(db_path, clock=clock)
    holder = sqlite3.connect(db_path, isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    out: list[Any] = []

    def run() -> None:
        out.append(_send(Api(server, key_a), _it()))

    thread = threading.Thread(target=run)
    thread.start()
    time.sleep(0.4)
    assert not out
    clock.advance(hours=2)
    holder.execute("COMMIT")
    holder.close()
    thread.join(10)
    assert out[0].status == 200
    assert _rows(db_path, "SELECT created_at FROM file_version") == [
        ("2026-01-01T02:00:00.000000Z",)
    ]
    assert _rows(db_path, "SELECT last_seen_at FROM artifact") == [
        ("2026-01-01T02:00:00.000000Z",)
    ]


def test_key_revoked_while_waiting_is_403(db_path: str, key_a: str) -> None:
    server = LedgerServer(db_path)
    holder = sqlite3.connect(db_path, isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    out: list[Any] = []
    thread = threading.Thread(
        target=lambda: out.append(_send(Api(server, key_a), _it()))
    )
    thread.start()
    time.sleep(0.4)
    assert not out
    holder.execute("UPDATE host_key_source SET active = 0")
    holder.execute("COMMIT")
    holder.close()
    thread.join(10)
    assert out[0].status == 403
    assert _count(db_path, "file_version") == 0


def test_lost_race_returns_the_first_result(
    api: Api, db_path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Se o evento já está gravado mas a leitura de reentregas não o viu, o
    ``ON CONFLICT DO NOTHING`` o pega e o resultado volta como reentrega."""
    item = _it()
    first = _ok(api, item)["results"][0]
    real = batch_plan._reentregas
    calls = {"n": 0}

    def blind(conn: sqlite3.Connection, ids: Any) -> dict[str, dict[str, Any]]:
        calls["n"] += 1
        return {} if calls["n"] == 1 else real(conn, ids)

    monkeypatch.setattr(batch, "_reentregas", blind)
    body = _ok(api, item)
    [r] = body["results"]
    assert r["replayed"] is True and r["version_id"] == first["version_id"]
    assert _count(db_path, "file_version") == 1
    # a contagem do artefato desfez a versão que não entrou
    assert _rows(db_path, "SELECT ref_count FROM artifact") == [(1,)]


def test_lost_race_on_the_pair_is_a_duplicate(
    api: Api, db_path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ok(api, _it(verified=True))
    real = batch_plan._pares_verificados
    calls = {"n": 0}

    def blind(conn: sqlite3.Connection, pares: Any) -> Any:
        calls["n"] += 1
        return {} if calls["n"] == 1 else real(conn, pares)

    monkeypatch.setattr(batch, "_pares_verificados", blind)
    [r] = _ok(api, _it(verified=True))["results"]
    assert r["outcome"] == "duplicate" and r["replayed"] is False
    assert (r["verified"], r["object_ok"]) == (True, True)
    assert _count(db_path, "file_version") == 1
    assert _rows(db_path, "SELECT ref_count FROM artifact") == [(1,)]


# --- contagens e integridade -------------------------------------------------------------


def test_counts(api: Api) -> None:
    _ok(api, _it("fonte-a/a.csv", A, verified=True))
    again = _it("fonte-a/a.csv", A, verified=True)
    body = _ok(
        api,
        again,
        _it("fonte-a/b.csv", A),
        _it("fonte-a/c.csv", B),
    )
    assert body["counts"] == {
        "inserted": 1,
        "duplicate": 1,
        "alias": 1,
        "replayed": 0,
        "healed": 0,
        "reobserved": 0,
        "repaired": 0,
    }


def test_counts_function_matches_the_results() -> None:
    results = [
        {
            "outcome": "inserted",
            "replayed": True,
            "healed": False,
            "reobserved": False,
            "repaired": False,
        },
        {
            "outcome": "duplicate",
            "replayed": False,
            "healed": True,
            "reobserved": True,
            "repaired": True,
        },
    ]
    assert batch.contagens(results) == {
        "inserted": 1,
        "duplicate": 1,
        "alias": 0,
        "replayed": 1,
        "healed": 1,
        "reobserved": 1,
        "repaired": 1,
    }


def test_route_writes_what_plan_decided(api: Api) -> None:
    items = [_it("fonte-a/a.csv", A), _it("fonte-a/b.csv", B)]
    _ok(api, _it("fonte-a/a.csv", A, verified=True))
    plan = api.post(
        "/batch/plan",
        {
            "items": [
                {"original_path": i["original_path"], "sha256": i["sha256"]}
                for i in items
            ]
        },
    ).json["results"]
    assert [p["action"] for p in plan] == ["skip", "upload"]


def test_database_stays_consistent(api: Api, db_path: str) -> None:
    _ok(
        api,
        *[
            _it(f"fonte-a/{n}.csv", sha_of(str(n % 7)), verified=n % 2 == 0)
            for n in range(40)
        ],
    )
    conn = db.connect(db_path)
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        conn.close()
