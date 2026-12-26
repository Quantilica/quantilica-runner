"""Plano do lote (``POST batch/plan``): só lê, decide e não grava."""

from __future__ import annotations

from typing import Any

from quantilica.core.ledger_contract import PlanResponse

from .api import Api
from .data import immutable, item, pair, sha

SHA = "a" * 64


def _plan(api: Api, *entries: dict[str, Any]) -> list[dict[str, Any]]:
    resp = api.post("/batch/plan", {"items": [pair(e) for e in entries]})
    assert resp.status == 200, resp.raw
    PlanResponse.model_validate(resp.json)
    return resp.json["results"]


def _store(api: Api, *entries: dict[str, Any]) -> None:
    resp = api.post("/batch", {"items": list(entries)})
    assert resp.status == 200, resp.raw


def test_free_path_uploads_to_the_original_path(api: Api, source: str) -> None:
    a = item(source, "livre.csv", "livre")
    [r] = _plan(api, a)
    assert (r["index"], r["action"], r["diverted"], r["reason"]) == (
        0,
        "upload",
        False,
        None,
    )
    assert r["original_path"] == a["original_path"]
    assert r["gdrive_path"] == a["original_path"]


def test_verified_pair_is_skipped(api: Api, source: str) -> None:
    a = item(source, "skip.csv", "skip", verified=True)
    _store(api, a)
    [r] = _plan(api, a)
    assert r["action"] == "skip" and r["diverted"] is False


def test_object_already_in_the_immutable_folder_is_skipped(
    api: Api, source: str
) -> None:
    owner = item(source, "imut.csv", "dono", verified=True)
    _store(api, owner)
    novo = item(source, "imut.csv", "novo")
    _store(api, {**novo, "verified": True, "gdrive_path": immutable(novo)})
    [r] = _plan(api, novo)
    assert r["action"] == "skip"


def test_same_content_elsewhere_is_an_alias(api: Api, source: str) -> None:
    a = item(source, "velho.csv", "mesmo", verified=True)
    _store(api, a)
    b = item(source, "novo.csv", "mesmo")
    b["sha256"] = a["sha256"]
    [r] = _plan(api, b)
    assert r["action"] == "alias"
    assert r["gdrive_path"] == a["original_path"]


def test_alias_is_ignored_when_the_artifact_is_not_verified(
    api: Api, source: str
) -> None:
    a = item(source, "pend.csv", "pend")
    _store(api, a)
    b = item(source, "outro.csv", "pend")
    b["sha256"] = a["sha256"]
    [r] = _plan(api, b)
    assert r["action"] == "upload"


def test_path_occupied_by_other_content_diverts_to_the_immutable_path(
    api: Api, source: str
) -> None:
    _store(api, item(source, "oc.csv", "primeiro", verified=True))
    other = item(source, "oc.csv", "segundo")
    [r] = _plan(api, other)
    assert (r["action"], r["diverted"]) == ("upload", True)
    assert r["gdrive_path"] == immutable(other)


def test_second_content_of_one_path_in_the_same_plan_is_diverted(
    api: Api, source: str
) -> None:
    one = item(source, "dois.csv", "um")
    two = item(source, "dois.csv", "dois")
    first, second = _plan(api, one, two)
    assert (first["action"], first["diverted"]) == ("upload", False)
    assert (second["action"], second["diverted"]) == ("upload", True)
    assert second["gdrive_path"] == immutable(two)


def test_the_same_pair_twice_in_a_plan_is_not_diverted(api: Api, source: str) -> None:
    a = item(source, "rep.csv", "rep")
    first, second = _plan(api, a, a)
    assert first == {**second, "index": 0}
    assert second["diverted"] is False


def test_unverified_version_does_not_count_as_stored(api: Api, source: str) -> None:
    a = item(source, "nv.csv", "nv")
    _store(api, a)
    [r] = _plan(api, a)
    assert r["action"] == "upload"


def test_non_ascii_and_case_paths_are_distinct(api: Api, source: str) -> None:
    lower = item(source, "ação.csv", "minusculo", verified=True)
    _store(api, lower)
    upper = {**item(source, "AÇÃO.csv", "maiusculo")}
    [r] = _plan(api, lower)
    assert r["action"] == "skip"
    [r] = _plan(api, upper)
    assert r["action"] == "upload" and r["diverted"] is False


def test_plan_does_not_write(api: Api, source: str) -> None:
    a = item(source, "pl.csv", "pl")
    _plan(api, a)
    lookup = api.post("/plan/lookup", {"paths": [a["original_path"]]})
    assert lookup.json["paths"] == {}
    assert api.get(f"/sources/{source}/current").json["data"] == []


def test_shape_errors_are_400(api: Api) -> None:
    assert api.post("/batch/plan", {"itens": []}).status == 400
    assert api.post("/batch/plan", {"items": []}).status == 400
    assert api.post("/batch/plan", raw=b"{").status == 400


def test_invalid_item_is_422_with_the_index(api: Api) -> None:
    resp = api.post(
        "/batch/plan",
        {
            "items": [
                {"original_path": "f/x.csv", "sha256": SHA},
                {"original_path": "/f/x.csv", "sha256": "zz"},
            ]
        },
    )
    assert resp.status == 422
    assert resp.problem_type == "validation-error"
    assert {e["index"] for e in resp.json["errors"]} == {1}


def test_too_many_items_is_413(api: Api) -> None:
    entries = [
        {"original_path": f"f/{n}.csv", "sha256": sha(str(n))} for n in range(501)
    ]
    resp = api.post("/batch/plan", {"items": entries})
    assert resp.status == 413
    assert resp.problem_type == "batch-too-large"


def test_body_too_large_is_413(api: Api) -> None:
    resp = api.post("/batch/plan", raw=b" " * (5 * 1024 * 1024))
    assert resp.status == 413
    assert resp.problem_type == "payload-too-large"


def test_plan_needs_a_credential(api: Api) -> None:
    resp = api.post(
        "/batch/plan",
        {"items": [{"original_path": "f/x.csv", "sha256": SHA}]},
        key=None,
    )
    assert resp.status == 401
