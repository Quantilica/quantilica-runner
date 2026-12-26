"""Lote (``POST batch``): gravação, reobservação, reentrega, limites e atomicidade."""

from __future__ import annotations

from typing import Any

import pytest
from quantilica.core.ledger_contract import BatchResponse

from .api import Api
from .data import EARLY, LATE, MIDDLE, immutable, item, pair, uid

pytestmark = pytest.mark.contract


def _send(api: Api, *items: dict[str, Any]):
    return api.post("/batch", {"items": list(items)})


def _ok(api: Api, *items: dict[str, Any]) -> dict[str, Any]:
    resp = _send(api, *items)
    assert resp.status == 200, resp.raw
    BatchResponse.model_validate(resp.json)
    return resp.json


def _versions(api: Api, entry: dict[str, Any]) -> list[dict[str, Any]]:
    """Versões verificadas do caminho (o que ``plan/lookup`` lista)."""
    resp = api.post("/plan/lookup", {"paths": [entry["original_path"]]})
    assert resp.status == 200
    return resp.json["paths"].get(entry["original_path"], [])


def test_full_flow_plan_insert_replay_duplicate_alias_and_diversion(
    api: Api, source: str
) -> None:
    a = item(source, "a.csv", "conteudo-a")
    plan = api.post("/batch/plan", {"items": [pair(a)]}).json["results"][0]
    assert plan["action"] == "upload" and plan["gdrive_path"] == a["original_path"]
    up = {**a, "verified": True, "gdrive_path": a["original_path"]}
    first = _ok(api, up)["results"][0]
    assert (first["outcome"], first["verified"]) == ("inserted", True)
    assert first["gdrive_path"] == a["original_path"]
    # a reentrega devolve o mesmo resultado sem duplicar
    again = _ok(api, up)["results"][0]
    assert again["replayed"] is True and again["version_id"] == first["version_id"]
    # o mesmo par: skip no plano, duplicado no lote
    assert (
        api.post("/batch/plan", {"items": [pair(a)]}).json["results"][0]["action"]
        == "skip"
    )
    dup = _ok(api, {**a, "event_id": uid()})["results"][0]
    assert dup["outcome"] == "duplicate" and dup["verified"] is True
    # outro caminho, mesmo conteúdo: alias
    b = item(source, "b.csv", "conteudo-a")
    b["sha256"] = a["sha256"]
    alias_plan = api.post("/batch/plan", {"items": [pair(b)]}).json["results"][0]
    assert alias_plan["action"] == "alias"
    assert alias_plan["gdrive_path"] == a["original_path"]
    alias = _ok(api, b)["results"][0]
    assert alias["outcome"] == "alias" and alias["gdrive_path"] == a["original_path"]
    # o caminho de a.csv ocupado por outro conteúdo: desvio para _versoes/
    c = item(source, "a.csv", "conteudo-novo")
    diverted = api.post("/batch/plan", {"items": [pair(c)]}).json["results"][0]
    assert diverted["action"] == "upload" and diverted["diverted"] is True
    assert diverted["gdrive_path"] == immutable(c)
    stored = _ok(api, {**c, "verified": True, "gdrive_path": immutable(c)})
    assert stored["results"][0]["outcome"] == "inserted"
    assert stored["results"][0]["diverted_to"] == immutable(c)


def test_unverified_item_is_inserted_pending(api: Api, source: str) -> None:
    body = _ok(api, item(source, "p.csv", "p", etag='"e"', content_type="text/csv"))
    [r] = body["results"]
    assert r["outcome"] == "inserted"
    assert (r["verified"], r["gdrive_path"], r["object_ok"]) == (False, None, True)
    assert (r["replayed"], r["healed"], r["reobserved"], r["repaired"]) == (False,) * 4
    assert r["warnings"] == [] and r["diverted_to"] is None
    assert body["counts"] == {
        "inserted": 1,
        "duplicate": 0,
        "alias": 0,
        "replayed": 0,
        "healed": 0,
        "reobserved": 0,
        "repaired": 0,
    }


def test_results_keep_the_order_of_the_items(api: Api, source: str) -> None:
    entries = [item(source, f"{n}.csv", f"c{n}") for n in "zay"]
    body = _ok(api, *entries)
    assert [r["original_path"] for r in body["results"]] == [
        e["original_path"] for e in entries
    ]
    assert [r["index"] for r in body["results"]] == [0, 1, 2]


def test_identical_batch_resent_gives_the_same_answer_without_duplicating(
    api: Api, source: str
) -> None:
    entries = [
        item(source, "r1.csv", "r1", verified=True),
        item(source, "r2.csv", "r2"),
    ]
    first = _ok(api, *entries)
    second = _ok(api, *entries)
    assert second["counts"]["replayed"] == 2
    for before, after in zip(first["results"], second["results"], strict=True):
        assert after["replayed"] is True
        assert after["version_id"] == before["version_id"]
        assert after["outcome"] == before["outcome"]
    assert len(_versions(api, entries[0])) == 1


def test_duplicate_heals_only_what_was_empty(api: Api, source: str) -> None:
    a = item(source, "h.csv", "h", verified=True)
    _ok(api, a)
    healed = _ok(api, {**a, "event_id": uid(), "etag": '"novo"'})["results"][0]
    assert healed["outcome"] == "duplicate" and healed["healed"] is True
    other = _ok(api, {**a, "event_id": uid(), "etag": '"outro"'})["results"][0]
    assert other["healed"] is False


def test_reobservation_a_b_a(api: Api, source: str) -> None:
    a = item(source, "x.csv", "a", verified=True, observed_at=EARLY)
    first = _ok(api, a)["results"][0]
    b = item(source, "x.csv", "b", observed_at=MIDDLE)
    _ok(api, {**b, "verified": True, "gdrive_path": immutable(b)})
    back = item(source, "x.csv", "a", observed_at=LATE)
    back["sha256"] = a["sha256"]
    body = _ok(api, {**back, "verified": True, "gdrive_path": a["original_path"]})
    [r] = body["results"]
    assert (r["outcome"], r["reobserved"], r["version_id"]) == (
        "duplicate",
        True,
        first["version_id"],
    )
    assert body["counts"]["reobserved"] == 1


def test_reobservation_never_lowers_observed_at(api: Api, source: str) -> None:
    a = item(source, "o.csv", "o", verified=True, observed_at=LATE)
    _ok(api, a)
    older = _ok(api, {**a, "event_id": uid(), "observed_at": EARLY})["results"][0]
    assert older["outcome"] == "duplicate"
    current = api.get(f"/sources/{source}/current")
    assert current.json["data"][0]["observed_at"] == LATE


def test_duplicates_of_one_pair_in_a_batch_are_merged(api: Api, source: str) -> None:
    a = item(source, "m.csv", "m", verified=True)
    _ok(api, a)
    body = _ok(
        api,
        {**a, "event_id": uid(), "etag": '"a"'},
        {**a, "event_id": uid(), "content_type": "text/csv", "observed_at": LATE},
    )
    assert [r["healed"] for r in body["results"]] == [True, True]


def test_event_id_reused_for_other_content_warns_and_does_not_write(
    api: Api, source: str
) -> None:
    first_item = item(source, "e1.csv", "e1", verified=True)
    first = _ok(api, first_item)["results"][0]
    reused = {
        **item(source, "e2.csv", "e2", verified=True),
        "event_id": first_item["event_id"],
    }
    [r] = _ok(api, reused)["results"]
    assert r["replayed"] is True and r["version_id"] == first["version_id"]
    assert len(r["warnings"]) == 1
    assert _versions(api, reused) == []


def test_event_id_repeated_in_the_batch_is_422(api: Api, source: str) -> None:
    one = item(source, "d1.csv", "d1", verified=True)
    two = {**item(source, "d2.csv", "d2", verified=True), "event_id": one["event_id"]}
    resp = _send(api, one, two)
    assert resp.status == 422
    assert resp.problem_type == "validation-error"
    assert resp.json["errors"] == [
        {"index": 1, "field": "event_id", "message": "repetido no lote"}
    ]
    assert _versions(api, one) == []


def test_invalid_item_is_422_with_the_index_and_nothing_is_written(
    api: Api, source: str
) -> None:
    good = item(source, "bom.csv", "bom", verified=True)
    bad = item(source, "ruim.csv", "ruim", verified=True, gdrive_path=f"{source}/x.csv")
    resp = _send(api, good, bad)
    assert resp.status == 422
    assert [e["index"] for e in resp.json["errors"]] == [1]
    assert _versions(api, good) == []


def test_verified_without_gdrive_path_is_422(api: Api, source: str) -> None:
    bad = {**item(source, "g.csv", "g"), "verified": True}
    resp = _send(api, bad)
    assert resp.status == 422
    assert resp.json["errors"][0]["index"] == 0


def test_alias_of_an_upload_earlier_in_the_same_batch(api: Api, source: str) -> None:
    a = item(source, "n1.csv", "n", verified=True)
    b = item(source, "n2.csv", "n")
    b["sha256"] = a["sha256"]
    body = _ok(api, a, b)
    assert [r["outcome"] for r in body["results"]] == ["inserted", "alias"]
    assert body["results"][1]["gdrive_path"] == a["original_path"]


def test_two_contents_to_one_path_in_the_same_batch_is_422(
    api: Api, source: str
) -> None:
    one = item(source, "w.csv", "um", verified=True)
    two = item(source, "w.csv", "dois", verified=True)
    resp = _send(api, one, two)
    assert resp.status == 422
    assert _versions(api, one) == []


def test_upload_to_a_path_owned_by_other_content_is_422(api: Api, source: str) -> None:
    _ok(api, item(source, "v.csv", "dono", verified=True))
    resp = _send(api, item(source, "v.csv", "intruso", verified=True))
    assert resp.status == 422


def test_batch_is_atomic(api: Api, source: str) -> None:
    good = item(source, "at1.csv", "at1", verified=True)
    clash = item(source, "at2.csv", "at2", verified=True)
    other = item(source, "at2.csv", "at2b", verified=True)
    assert _send(api, good, clash, other).status == 422
    assert _versions(api, good) == []


def test_shape_errors_are_400(api: Api) -> None:
    assert api.post("/batch", {"itens": []}).status == 400
    assert api.post("/batch", {"items": []}).status == 400
    assert api.post("/batch", {"items": "x"}).status == 400
    assert api.post("/batch", raw=b"{").status == 400


def test_too_many_items_is_413(api: Api, source: str) -> None:
    entries = [item(source, f"{n}.csv", f"c{n}") for n in range(501)]
    resp = _send(api, *entries)
    assert resp.status == 413
    assert resp.problem_type == "batch-too-large"
    assert resp.json["title"] == "Lote grande demais"
    assert resp.json["limit"] <= 500


def test_body_too_large_is_413(api: Api) -> None:
    resp = api.post("/batch", raw=b" " * (5 * 1024 * 1024))
    assert resp.status == 413
    assert resp.problem_type == "payload-too-large"


def test_a_key_needs_the_credential(api: Api, source: str) -> None:
    resp = api.post("/batch", {"items": [item(source, "k.csv", "k")]}, key=None)
    assert resp.status == 401


def test_the_unknown_run_of_a_batch_becomes_a_provisional_one(
    api: Api, source: str
) -> None:
    run_uid = uid()
    _ok(api, item(source, "run.csv", "run", run_uid=run_uid))
    resp = api.get(f"/runs/{run_uid}")
    assert resp.status == 200
    assert resp.json["data"]["status"] == "running"


def test_nul_in_a_text_is_422(api: Api, source: str) -> None:
    resp = _send(api, item(source, "nul.csv", "nul", url="http://x/\u0000y"))
    assert resp.status == 422


# --- ordem de gravação, desempate e fontes que dividem caminho ---------------------

#: SHA-256 fixos, iguais nos dois alvos: a ordem entre eles decide o desempate.
HIGH = "f" * 64
LOW = "0" * 63 + "1"


@pytest.mark.parametrize("high_first", [True, False])
def test_same_instant_tie_is_broken_by_path_sha_order_not_by_item_order(
    api: Api, source: str, high_first: bool
) -> None:
    path = f"{source}/dados/empate.csv"
    high = item(
        source, "empate.csv", "alto", observed_at=EARLY, sha256=HIGH, manifest={"k": 1}
    )
    low = item(
        source, "empate.csv", "baixo", observed_at=EARLY, sha256=LOW, manifest={"k": 1}
    )
    high.update(verified=True, gdrive_path=path)
    low.update(verified=True, gdrive_path=immutable(low))
    _ok(api, *((high, low) if high_first else (low, high)))
    current = api.get(f"/sources/{source}/current")
    assert current.status == 200
    assert [i["sha256"] for i in current.json["data"]] == [HIGH]
    latest = api.get(f"/versions/latest?source_id={source}&dataset_id=dados")
    assert latest.status == 200, latest.raw
    assert latest.json["data"]["sha256"] == HIGH


def test_reobservation_ignores_a_newer_version_of_another_source(
    api: Api, source: str, other: str
) -> None:
    a = item(source, "x.csv", "a", verified=True, observed_at=EARLY)
    path = a["original_path"]
    b = item(other, "x.csv", "b", observed_at=MIDDLE, original_path=path)
    _ok(api, a)
    _ok(api, {**b, "verified": True, "gdrive_path": immutable(b)})
    back = {**a, "event_id": uid(), "observed_at": LATE}
    [r] = _ok(api, back)["results"]
    assert (r["outcome"], r["reobserved"]) == ("duplicate", False)


def test_new_content_on_a_path_shared_with_another_source_is_inserted(
    api: Api, source: str, other: str
) -> None:
    a = item(source, "c.csv", "a", verified=True)
    _ok(api, a)
    b = item(other, "c.csv", "b", original_path=a["original_path"])
    [r] = _ok(api, b)["results"]
    assert (r["outcome"], r["verified"]) == ("inserted", False)
