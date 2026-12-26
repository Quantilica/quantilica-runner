"""Leituras: vigentes, plano por fonte, última versão, órfãos e consulta por caminho."""

from __future__ import annotations

from typing import Any

import pytest
from quantilica.core.ledger_contract import (
    CurrentManyResponse,
    CurrentOneResponse,
    LatestVersionResponse,
    LookupResponse,
    OrphansResponse,
    PlanAcrossResponse,
    SourcePlanResponse,
)

from .api import Api
from .data import EARLY, LATE, MIDDLE, immutable, item, sha

pytestmark = pytest.mark.contract


def _store(api: Api, *entries: dict[str, Any]) -> None:
    resp = api.post("/batch", {"items": list(entries)})
    assert resp.status == 200, resp.raw


def _verified(source: str, name: str, content: str, **over: Any) -> dict[str, Any]:
    return item(source, name, content, verified=True, **over)


def _etag(resp) -> str:
    return resp.headers["ETag"]


def _current(api: Api, source: str, query: str = "", **kw: Any):
    return api.get(f"/sources/{source}/current{query}", **kw)


def _many(api: Api, sources: list[str], query: str = "", **kw: Any):
    return api.get(f"/current?sources={','.join(sources)}{query}", **kw)


# --- vigentes de uma fonte ---------------------------------------------------------


def test_current_pages_by_after_and_carries_the_plan_and_meta(
    api: Api, source: str
) -> None:
    entries = [_verified(source, f"p{i}.csv", f"p{i}") for i in range(5)]
    _store(api, *entries)
    paths = sorted(e["original_path"] for e in entries)
    page = _current(api, source, "?limit=2")
    assert page.status == 200
    CurrentOneResponse.model_validate(page.json)
    assert [i["path"] for i in page.json["data"]] == paths[:2]
    assert page.json["source_id"] == source
    assert page.json["count"] == 5
    meta = page.json["meta"]
    assert (meta["view"], meta["count"], meta["total"], meta["limit"]) == (
        "current",
        2,
        5,
        2,
    )
    assert meta["after"] is None and meta["next_after"] == paths[1]
    assert _etag(page) == f'"{page.json["signature"]}"'
    second = _current(
        api,
        source,
        f"?limit=2&after={meta['next_after']}&signature={page.json['signature']}",
    )
    assert second.status == 200
    assert [i["path"] for i in second.json["data"]] == paths[2:4]
    last = _current(api, source, f"?limit=2&after={second.json['meta']['next_after']}")
    assert [i["path"] for i in last.json["data"]] == paths[4:]
    assert last.json["meta"]["next_after"] is None


def test_current_item_has_the_fields_of_the_contract(api: Api, source: str) -> None:
    entry = _verified(source, "campos.csv", "campos", etag='"e1"')
    _store(api, entry)
    [row] = _current(api, source).json["data"]
    assert row["path"] == entry["original_path"]
    assert (row["sha256"], row["source_id"], row["dataset_id"]) == (
        entry["sha256"],
        source,
        "dados",
    )
    assert row["size_bytes"] == entry["size_bytes"] and row["url"] == entry["url"]
    assert row["gdrive_path"] == entry["original_path"]
    assert row["gdrive_issue"] is None
    assert "manifest" not in row
    with_manifest = _current(api, source, "?manifest=true").json["data"][0]
    assert "manifest" in with_manifest


def test_current_of_an_unknown_source_is_empty(api: Api, source: str) -> None:
    resp = _current(api, source)
    assert resp.status == 200
    assert resp.json["data"] == [] and resp.json["count"] == 0


def test_current_keeps_only_the_newest_version_of_a_path(api: Api, source: str) -> None:
    old = _verified(source, "v.csv", "velho", observed_at=EARLY)
    new = item(source, "v.csv", "novo", observed_at=LATE)
    _store(api, old)
    _store(api, {**new, "verified": True, "gdrive_path": immutable(new)})
    [row] = _current(api, source).json["data"]
    assert row["sha256"] == new["sha256"]
    assert row["gdrive_path"] == immutable(new)


def test_current_304_with_the_etag_and_new_data_invalidate_it(
    api: Api, source: str
) -> None:
    _store(api, _verified(source, "a.csv", "a"))
    first = _current(api, source)
    tag = _etag(first)
    same = _current(api, source, headers={"If-None-Match": tag})
    assert same.status == 304 and same.raw == b""
    assert same.headers["ETag"] == tag
    listed = _current(api, source, headers={"If-None-Match": f'"x", {tag}'})
    assert listed.status == 304
    other = _current(api, source, headers={"If-None-Match": '"outra"'})
    assert other.status == 200
    _store(api, _verified(source, "b.csv", "b"))
    changed = _current(api, source, headers={"If-None-Match": tag})
    assert changed.status == 200 and len(changed.json["data"]) == 2
    assert _etag(changed) != tag


def test_current_with_the_signature_of_another_plan_is_412(
    api: Api, source: str
) -> None:
    _store(api, _verified(source, "a.csv", "a"))
    resp = _current(api, source, "?signature=" + "0" * 40)
    assert resp.status == 412
    assert resp.problem_type == "conflict"
    assert resp.json["title"] == "O plano mudou"
    assert resp.headers["ETag"]
    assert resp.json["signature"]


def test_current_signature_of_the_page_still_matches_after_a_paging(
    api: Api, source: str
) -> None:
    _store(api, *[_verified(source, f"s{i}.csv", f"s{i}") for i in range(3)])
    first = _current(api, source, "?limit=1")
    sig = first.json["signature"]
    ok = _current(
        api,
        source,
        f"?limit=1&after={first.json['meta']['next_after']}&signature={sig}",
    )
    assert ok.status == 200
    _store(api, _verified(source, "zz.csv", "zz"))
    stale = _current(api, source, f"?limit=1&signature={sig}")
    assert stale.status == 412


def test_current_view_excluded_lists_what_the_exclusions_hide(
    api: Api, source: str
) -> None:
    keep = _verified(source, "fica.csv", "fica")
    drop = _verified(source, "sai.csv", "sai")
    _store(api, keep, drop)
    before = _current(api, source).json
    assert [i["path"] for i in before["data"]] == sorted(
        [keep["original_path"], drop["original_path"]]
    )
    put = api.put(f"/exclusions/sha/{drop['sha256']}", {"reason": "ruim"})
    assert put.status == 201
    after = _current(api, source)
    assert [i["path"] for i in after.json["data"]] == [keep["original_path"]]
    assert after.json["signature"] != before["signature"]
    assert after.json["excluded"] == 1
    hidden = _current(api, source, "?view=excluded")
    assert hidden.status == 200
    CurrentOneResponse.model_validate(hidden.json)
    assert [i["path"] for i in hidden.json["data"]] == [drop["original_path"]]
    assert hidden.json["meta"]["view"] == "excluded"
    assert hidden.json["meta"]["total"] == 1
    api.delete(f"/exclusions/sha/{drop['sha256']}")
    assert len(_current(api, source).json["data"]) == 2


def test_current_view_excluded_by_path_exclusion(api: Api, source: str) -> None:
    entry = _verified(source, "cam.csv", "cam")
    _store(api, entry)
    body = {
        "original_path": entry["original_path"],
        "sha256": entry["sha256"],
        "reason": "r",
    }
    assert api.put("/exclusions/path", body).status == 201
    assert _current(api, source).json["data"] == []
    assert _current(api, source).json["path_excluded"] == 1
    api.delete(
        f"/exclusions/path?original_path={entry['original_path']}&sha256={entry['sha256']}"
    )
    assert len(_current(api, source).json["data"]) == 1


def test_current_the_use_previous_exclusion_brings_back_the_older_version(
    api: Api, source: str
) -> None:
    old = _verified(source, "u.csv", "antigo", observed_at=EARLY)
    new = item(source, "u.csv", "recente", observed_at=LATE)
    _store(api, old)
    _store(api, {**new, "verified": True, "gdrive_path": immutable(new)})
    assert _current(api, source).json["data"][0]["sha256"] == new["sha256"]
    put = api.put(
        f"/exclusions/sha/{new['sha256']}", {"reason": "r", "use_previous": True}
    )
    assert put.status == 201
    assert _current(api, source).json["data"][0]["sha256"] == old["sha256"]
    api.delete(f"/exclusions/sha/{new['sha256']}")


# --- vigentes de várias fontes -----------------------------------------------------


def test_current_of_many_sources_picks_the_newest_and_orders_the_plans(
    api: Api, source: str, other: str
) -> None:
    a = _verified(source, "p.csv", "a", observed_at=MIDDLE)
    b = item(other, "x.csv", "b", observed_at=LATE, original_path=a["original_path"])
    _store(api, a)
    _store(api, {**b, "verified": True, "gdrive_path": immutable(b)})
    resp = _many(api, [other, source])
    assert resp.status == 200
    CurrentManyResponse.model_validate(resp.json)
    assert resp.json["sources"] == [other, source]
    assert list(resp.json["plans"]) == [other, source]
    assert [i["source_id"] for i in resp.json["data"]] == [other]
    assert _etag(resp) == f'"{resp.json["signature"]}"'
    again = _many(api, [other, source, other], headers={"If-None-Match": _etag(resp)})
    assert again.status in (200, 304)


def test_current_of_many_sources_304_and_412(api: Api, source: str, other: str) -> None:
    _store(api, _verified(source, "a.csv", "a"), _verified(other, "b.csv", "b"))
    resp = _many(api, [source, other])
    same = _many(api, [source, other], headers={"If-None-Match": _etag(resp)})
    assert same.status == 304 and same.raw == b""
    bad = _many(api, [source, other], "&signature=nao-e-esta")
    assert bad.status == 412
    ok = _many(api, [source, other], f"&signature={resp.json['signature']}")
    assert ok.status == 200
    assert len(resp.json["data"]) == 2


def test_current_of_many_sources_with_gdrive_has_a_composite_etag(
    api: Api, source: str, other: str
) -> None:
    a = _verified(source, "p.csv", "a", observed_at=MIDDLE)
    b = item(other, "x.csv", "b", observed_at=LATE, original_path=a["original_path"])
    _store(api, a)
    _store(api, {**b, "verified": True, "gdrive_path": immutable(b)})
    resp = _many(api, [source, other], "&with=gdrive&limit=1")
    assert resp.status == 200
    CurrentManyResponse.model_validate(resp.json)
    tag = _etag(resp)
    assert "." in tag
    assert resp.json["meta"]["with"] == "gdrive"
    assert resp.json["meta"]["drive_token"]
    again = _many(api, [source, other], "&with=gdrive", headers={"If-None-Match": tag})
    assert again.status == 304
    plain = _many(api, [source, other], headers={"If-None-Match": tag})
    assert plain.status == 200


def test_current_one_source_with_gdrive(api: Api, source: str) -> None:
    _store(api, _verified(source, "g.csv", "g"))
    resp = _current(api, source, "?with=gdrive")
    assert resp.status == 200
    assert resp.json["meta"]["with"] == "gdrive" and resp.json["meta"]["drive_token"]
    assert "." in _etag(resp)
    assert (
        _current(
            api, source, "?with=gdrive", headers={"If-None-Match": _etag(resp)}
        ).status
        == 304
    )
    other_tag = _current(api, source, headers={"If-None-Match": _etag(resp)})
    assert other_tag.status == 200


def test_current_lists_pending_versions_without_a_gdrive_path(
    api: Api, source: str
) -> None:
    _store(api, item(source, "pend.csv", "pend"))
    [row] = _current(api, source, "?with=gdrive").json["data"]
    assert row["gdrive_path"] is None
    assert row["path"] == f"{source}/dados/pend.csv"


def test_current_of_many_sources_excludes_what_the_exclusions_hide(
    api: Api, source: str, other: str
) -> None:
    a = _verified(source, "a.csv", "a")
    b = _verified(other, "b.csv", "b")
    _store(api, a, b)
    api.put(f"/exclusions/sha/{b['sha256']}", {"reason": "r"})
    shown = _many(api, [source, other])
    assert [i["path"] for i in shown.json["data"]] == [a["original_path"]]
    hidden = _many(api, [source, other], "&view=excluded")
    assert [i["path"] for i in hidden.json["data"]] == [b["original_path"]]
    api.delete(f"/exclusions/sha/{b['sha256']}")


# --- plano por fonte e entre fontes -----------------------------------------------


def test_plan_of_a_source_counts_sizes_and_exclusions(api: Api, source: str) -> None:
    a = _verified(source, "a.csv", "aaa")
    b = _verified(source, "b.csv", "bb")
    _store(api, a, b)
    resp = api.get(f"/sources/{source}/plan")
    assert resp.status == 200
    SourcePlanResponse.model_validate(resp.json)
    assert resp.json["source_id"] == source
    assert (resp.json["count"], resp.json["size_bytes"]) == (2, 5)
    assert (resp.json["without_size"], resp.json["excluded"]) == (0, 0)
    api.put(f"/exclusions/sha/{b['sha256']}", {"reason": "r"})
    after = api.get(f"/sources/{source}/plan").json
    assert (after["count"], after["excluded"]) == (1, 1)
    assert after["signature"] != resp.json["signature"]
    api.delete(f"/exclusions/sha/{b['sha256']}")


def test_plan_of_an_unknown_source_is_zero(api: Api, source: str) -> None:
    resp = api.get(f"/sources/{source}/plan")
    assert resp.status == 200
    assert (resp.json["count"], resp.json["size_bytes"]) == (0, 0)


def test_plan_across_sources_lists_the_asked_sources(
    api: Api, source: str, other: str
) -> None:
    _store(api, _verified(source, "a.csv", "a"), _verified(other, "b.csv", "bb"))
    resp = api.get(f"/plan?sources={source},{other}")
    assert resp.status == 200
    PlanAcrossResponse.model_validate(resp.json)
    assert list(resp.json["sources"]) == [source, other]
    assert resp.json["sources"][other]["count"] == 1
    assert (
        resp.json["sources"][source]["signature"]
        == api.get(f"/sources/{source}/plan").json["signature"]
    )


def test_plan_across_sources_without_the_filter_has_a_generated_at(
    api: Api, source: str
) -> None:
    _store(api, _verified(source, "a.csv", "a"))
    resp = api.get("/plan", record=False)
    assert resp.status == 200
    PlanAcrossResponse.model_validate(resp.json)
    assert resp.json["sources"][source]["count"] == 1


# --- última versão -----------------------------------------------------------------


def test_latest_version_of_a_dataset(api: Api, source: str) -> None:
    first = item(
        source, "a.csv", "a1", observed_at=EARLY, etag='"e1"', manifest={"k": 1}
    )
    second = item(
        source,
        "a.csv",
        "a2",
        observed_at=LATE,
        etag='"e2"',
        manifest={"source_meta": {"etag": '"e2"'}},
    )
    _store(api, first, second)
    resp = api.get(f"/versions/latest?source_id={source}&dataset_id=dados")
    assert resp.status == 200
    LatestVersionResponse.model_validate(resp.json)
    data = resp.json["data"]
    assert (data["sha256"], data["etag"], data["verified"]) == (
        second["sha256"],
        '"e2"',
        False,
    )
    assert data["manifest"]["source_meta"] == {"etag": '"e2"'}
    assert (
        data["source_id"] == source and data["original_path"] == second["original_path"]
    )


def test_latest_version_verified_only_skips_the_pending_ones(
    api: Api, source: str
) -> None:
    ok = _verified(source, "a.csv", "ok", observed_at=EARLY, manifest={"k": 1})
    pending = item(source, "b.csv", "pend", observed_at=LATE, manifest={"k": 2})
    _store(api, ok, pending)
    any_ = api.get(f"/versions/latest?source_id={source}&dataset_id=dados").json
    assert any_["data"]["sha256"] == pending["sha256"]
    only = api.get(
        f"/versions/latest?source_id={source}&dataset_id=dados&verified_only=true"
    ).json
    assert only["data"]["sha256"] == ok["sha256"]
    assert only["data"]["verified"] is True


def test_latest_version_without_data_is_404(api: Api, source: str) -> None:
    resp = api.get(f"/versions/latest?source_id={source}&dataset_id=nada")
    assert resp.status == 404
    assert resp.problem_type == "not-found"


def test_latest_version_without_the_source_is_422(api: Api) -> None:
    resp = api.get("/versions/latest")
    assert resp.status == 422
    assert resp.json["errors"][0]["loc"] == ["query", "source_id"]


# --- órfãos ------------------------------------------------------------------------


def _two_versions(api: Api, source: str, name: str = "a.csv"):
    older = _verified(source, name, f"{name}1", observed_at=EARLY)
    newer = item(source, name, f"{name}2", observed_at=MIDDLE)
    newer = {**newer, "verified": True, "gdrive_path": immutable(newer)}
    _store(api, older)
    _store(api, newer)
    return older, newer


def test_orphans_group_versions_by_path_newest_first(api: Api, source: str) -> None:
    older, newer = _two_versions(api, source)
    resp = api.get(f"/orphans?source_id={source}")
    assert resp.status == 200
    OrphansResponse.model_validate(resp.json)
    [group] = resp.json["data"]
    assert group["original_path"] == older["original_path"]
    assert [v["sha256"] for v in group["versions"]] == [
        newer["sha256"],
        older["sha256"],
    ]
    assert group["versions"][0]["gdrive_path"] == immutable(newer)
    assert group["versions"][1]["gdrive_path"] == older["original_path"]
    assert "manifest" not in group["versions"][0]
    assert resp.json["meta"]["count"] == 1 and resp.json["meta"]["next_after"] is None


def test_orphans_page_and_manifest(api: Api, source: str) -> None:
    _two_versions(api, source, "a.csv")
    _two_versions(api, source, "b.csv")
    first = api.get(f"/orphans?source_id={source}&limit=1&manifest=true")
    assert first.status == 200
    assert len(first.json["data"]) == 1
    assert "manifest" in first.json["data"][0]["versions"][0]
    after = first.json["meta"]["next_after"]
    assert after
    second = api.get(f"/orphans?source_id={source}&limit=1&after={after}")
    assert (
        second.json["data"][0]["original_path"]
        != first.json["data"][0]["original_path"]
    )


def test_orphans_list_a_path_with_a_single_version_too(api: Api, source: str) -> None:
    only = _verified(source, "so.csv", "so")
    _store(api, only)
    resp = api.get(f"/orphans?source_id={source}")
    assert resp.status == 200
    assert [g["original_path"] for g in resp.json["data"]] == [only["original_path"]]
    assert len(resp.json["data"][0]["versions"]) == 1


def test_orphans_of_an_unknown_source_are_empty(api: Api, source: str) -> None:
    resp = api.get(f"/orphans?source_id={source}")
    assert resp.status == 200
    assert resp.json["data"] == [] and resp.json["meta"]["count"] == 0


# --- consulta por caminho e por URL ------------------------------------------------


def test_lookup_by_paths_lists_the_verified_versions_newest_first(
    api: Api, source: str
) -> None:
    older, newer = _two_versions(api, source)
    pending = item(source, "p.csv", "p")
    _store(api, pending)
    resp = api.post(
        "/plan/lookup",
        {"paths": [older["original_path"], pending["original_path"], f"{source}/x"]},
    )
    assert resp.status == 200
    LookupResponse.model_validate(resp.json)
    assert list(resp.json) == ["paths", "urls"]
    assert list(resp.json["paths"]) == [older["original_path"]]
    got = resp.json["paths"][older["original_path"]]
    assert [v["sha256"] for v in got] == [newer["sha256"], older["sha256"]]
    assert "manifest" not in got[0]
    assert resp.json["urls"] == {}
    with_manifest = api.post(
        "/plan/lookup", {"paths": [older["original_path"]], "manifest": True}
    )
    assert "manifest" in with_manifest.json["paths"][older["original_path"]][0]


def test_lookup_by_url_of_a_source(api: Api, source: str) -> None:
    a = _verified(source, "u.csv", "u")
    _store(api, a)
    resp = api.post(
        "/plan/lookup",
        {"urls": [a["url"], f"{a['url']}/nada"], "source_id": source},
    )
    assert resp.status == 200
    assert list(resp.json["urls"]) == [a["url"]]
    [found] = resp.json["urls"][a["url"]]
    assert set(found) == {"size_bytes", "created_at", "observed_at", "last_seen_at"}
    assert found["size_bytes"] == a["size_bytes"]


def test_lookup_validation_and_limit(api: Api, source: str) -> None:
    assert api.post("/plan/lookup", {"urls": ["http://x"]}).status == 422
    assert api.post("/plan/lookup", raw=b"{").status == 400
    empty = api.post("/plan/lookup", {"paths": []})
    assert empty.status == 200
    assert empty.json == {"paths": {}, "urls": {}}
    too_many = api.post(
        "/plan/lookup", {"paths": [f"{source}/{i}" for i in range(20000)]}
    )
    assert too_many.status == 413
    assert too_many.problem_type == "batch-too-large"


def test_the_sha_of_the_test_content_is_stable(source: str) -> None:
    assert sha("x") == sha("x") and sha("x") != sha("y")
