"""Política: exclusões por conteúdo e por caminho, exceções do lake e importação."""

from __future__ import annotations

from typing import Any

import pytest
from quantilica.core.ledger_contract import (
    DeletedException,
    DeletedPath,
    DeletedSha,
    ExceptionPutResponse,
    ExceptionsResponse,
    ExclusionsResponse,
    ImportedExceptions,
    PutResponse,
)

from .api import Api
from .data import item, sha

pytestmark = pytest.mark.contract

WHO = "contrato"


def _store(api: Api, *entries: dict[str, Any]) -> None:
    assert api.post("/batch", {"items": list(entries)}).status == 200


def _mine(api: Api, *shas: str, kind: str | None = None) -> list[dict[str, Any]]:
    """Exclusões do teste, de uma listagem global (fora da comparação entre alvos)."""
    query = f"?limit=1000{'&kind=' + kind if kind else ''}"
    resp = api.get(f"/exclusions{query}", record=False)
    assert resp.status == 200
    ExclusionsResponse.model_validate(resp.json)
    return [row for row in resp.json["data"] if row["sha256"] in shas]


# --- exclusão por conteúdo ---------------------------------------------------------


def test_put_sha_creates_then_updates_and_normalizes(api: Api) -> None:
    digest = sha("s1")
    created = api.put(
        f"/exclusions/sha/{digest.upper()}", {"reason": " ruim ", "note": "n"}
    )
    assert created.status == 201
    PutResponse.model_validate(created.json)
    data = created.json["data"]
    assert created.json["created"] is True
    assert (data["kind"], data["sha256"], data["original_path"]) == (
        "sha",
        digest,
        None,
    )
    assert (data["reason"], data["note"], data["use_previous"]) == ("ruim", "n", False)
    updated = api.put(
        f"/exclusions/sha/{digest}", {"reason": "outro", "use_previous": True}
    )
    assert updated.status == 200
    assert updated.json["created"] is False
    assert updated.json["data"]["reason"] == "outro"
    assert updated.json["data"]["note"] is None
    assert updated.json["data"]["use_previous"] is True
    assert updated.json["data"]["created_at"] == data["created_at"]
    assert [r["reason"] for r in _mine(api, digest)] == ["outro"]
    api.delete(f"/exclusions/sha/{digest}")


def test_put_sha_validation(api: Api) -> None:
    digest = sha("s2")
    bad = api.put("/exclusions/sha/xyz", {"reason": "r"})
    assert bad.status == 422
    assert bad.json["title"] == "Dados inválidos"
    assert "SHA-256 inválido" in bad.json["detail"]
    empty = api.put(f"/exclusions/sha/{digest}", {"reason": "  "})
    assert empty.status == 422
    assert empty.json["errors"][0]["field"] == "reason"
    assert api.put(f"/exclusions/sha/{digest}", {"reason": "r", "x": 1}).status == 422
    assert api.put(f"/exclusions/sha/{digest}", {}).status == 422
    assert api.put(f"/exclusions/sha/{digest}", raw=b"{").status == 400
    assert _mine(api, digest) == []


def test_delete_sha_then_404(api: Api) -> None:
    digest = sha("s3")
    api.put(f"/exclusions/sha/{digest}", {"reason": "r"})
    done = api.delete(f"/exclusions/sha/{digest}")
    assert done.status == 200
    DeletedSha.model_validate(done.json)
    assert done.json == {"deleted": True, "sha256": digest}
    missing = api.delete(f"/exclusions/sha/{digest}")
    assert missing.status == 404
    assert missing.problem_type == "not-found"
    assert missing.json["detail"] == f"Exclusão não encontrada: {digest}"
    assert api.delete("/exclusions/sha/zz").status == 422
    assert _mine(api, digest) == []


# --- exclusão por caminho ----------------------------------------------------------


def test_put_path_needs_a_version_of_the_pair(api: Api, source: str) -> None:
    present = item(source, "tem.csv", "tem")
    _store(api, present)
    body = {
        "original_path": present["original_path"],
        "sha256": sha("outro-conteudo"),
        "reason": "r",
    }
    resp = api.put("/exclusions/path", body)
    assert resp.status == 422
    assert resp.json["title"] == "Dados inválidos"
    assert resp.json["detail"].startswith("Nenhuma versão com o caminho")
    nothing = api.put(
        "/exclusions/path",
        {
            "original_path": f"{source}/nada.csv",
            "sha256": present["sha256"],
            "reason": "r",
        },
    )
    assert nothing.status == 422


def test_put_path_creates_updates_and_deletes(api: Api, source: str) -> None:
    entry = item(source, "pe.csv", "pe")
    _store(api, entry)
    path, digest = entry["original_path"], entry["sha256"]
    body = {"original_path": path, "sha256": digest.upper(), "reason": "r", "note": "n"}
    created = api.put("/exclusions/path", body)
    assert created.status == 201
    PutResponse.model_validate(created.json)
    data = created.json["data"]
    assert (data["kind"], data["sha256"], data["original_path"]) == (
        "path",
        digest,
        path,
    )
    assert (data["reason"], data["note"], data["use_previous"]) == ("r", "n", False)
    updated = api.put("/exclusions/path", {**body, "reason": "novo"})
    assert updated.status == 200
    assert updated.json["data"]["reason"] == "novo" and updated.json["created"] is False
    [mine] = _mine(api, digest, kind="path")
    assert mine["original_path"] == path
    done = api.delete(f"/exclusions/path?original_path={path}&sha256={digest}")
    assert done.status == 200
    DeletedPath.model_validate(done.json)
    assert done.json == {"deleted": True, "original_path": path, "sha256": digest}
    again = api.delete(f"/exclusions/path?original_path={path}&sha256={digest}")
    assert again.status == 404
    assert again.json["detail"] == f"Exclusão não encontrada: {path} ({digest})"


def test_put_path_validation(api: Api, source: str) -> None:
    digest = sha("pv")
    base = {"original_path": f"{source}/a.csv", "sha256": digest, "reason": "r"}
    absolute = api.put(
        "/exclusions/path", {**base, "original_path": f"/{source}/a.csv"}
    )
    assert absolute.status == 422
    bad_sha = api.put("/exclusions/path", {**base, "sha256": "zz"})
    assert bad_sha.status == 422
    assert api.put("/exclusions/path", {**base, "reason": " "}).status == 422
    assert api.put("/exclusions/path", {"reason": "r"}).status == 422
    assert api.put("/exclusions/path", raw=b"[").status == 400


def test_delete_path_query_errors(api: Api, source: str) -> None:
    digest = sha("pq")
    missing = api.delete("/exclusions/path")
    assert missing.status == 422
    assert missing.json["title"] == "Erro de validação"
    assert missing.json["errors"][0]["loc"] == ["query", "original_path"]
    bad_sha = api.delete(f"/exclusions/path?original_path={source}/a&sha256=zz")
    assert bad_sha.status == 422
    assert bad_sha.json["title"] == "Dados inválidos"
    assert bad_sha.json["detail"] == "SHA-256 inválido: 'zz'"
    bad_path = api.delete(f"/exclusions/path?original_path=/abs&sha256={digest}")
    assert bad_path.status == 422
    assert bad_path.json["title"] == "Dados inválidos"
    assert "Caminho relativo inválido" in bad_path.json["detail"]


# --- listagem ----------------------------------------------------------------------


def test_list_exclusions_shape_kinds_and_paging(api: Api, source: str) -> None:
    entry = item(source, "li.csv", "li")
    other = sha("li-sha")
    _store(api, entry)
    api.put(f"/exclusions/sha/{other}", {"reason": "a"})
    api.put(
        "/exclusions/path",
        {
            "original_path": entry["original_path"],
            "sha256": entry["sha256"],
            "reason": "p",
        },
    )
    both = _mine(api, other, entry["sha256"])
    assert sorted((r["kind"], r["reason"]) for r in both) == [
        ("path", "p"),
        ("sha", "a"),
    ]
    assert [r["kind"] for r in _mine(api, other, entry["sha256"], kind="sha")] == [
        "sha"
    ]
    assert [r["kind"] for r in _mine(api, other, entry["sha256"], kind="path")] == [
        "path"
    ]
    page = api.get("/exclusions?limit=1&offset=0", record=False).json
    assert page["meta"]["count"] == 1 and page["meta"]["limit"] == 1
    assert page["meta"]["total"] >= 2 and page["meta"]["offset"] == 0
    assert set(both[0]) == {
        "kind",
        "sha256",
        "original_path",
        "reason",
        "note",
        "use_previous",
        "created_at",
    }
    api.delete(f"/exclusions/sha/{other}")
    api.delete(
        f"/exclusions/path?original_path={entry['original_path']}&sha256={entry['sha256']}"
    )
    assert _mine(api, other, entry["sha256"]) == []


@pytest.mark.parametrize(
    "query", ["limit=0", "limit=1001", "offset=-1", "kind=x", "limit=a"]
)
def test_list_exclusions_query_errors(api: Api, query: str) -> None:
    resp = api.get(f"/exclusions?{query}")
    assert resp.status == 422
    assert resp.json["title"] == "Erro de validação"
    assert resp.json["errors"][0]["loc"][0] == "query"


# --- exceções ----------------------------------------------------------------------


def _put_exception(api: Api, path: str, **extra: Any):
    body = {"path": path, "motivo": "m", "criado_por": WHO, **extra}
    return api.post("/exceptions", body)


def _exceptions(api: Api, source: str, query: str = "") -> dict[str, Any]:
    resp = api.get(f"/exceptions?source_id={source}{query}")
    assert resp.status == 200
    ExceptionsResponse.model_validate(resp.json)
    return resp.json


def test_put_exception_creates_then_updates(api: Api, source: str) -> None:
    path = f"{source}/x/*.zip"
    created = _put_exception(api, path, motivo=" m ")
    assert created.status == 201
    ExceptionPutResponse.model_validate(created.json)
    assert created.json["created"] is True
    data = created.json["data"]
    assert (data["path"], data["source_id"], data["motivo"]) == (path, source, "m")
    assert (data["criado_por"], data["expira_em"], data["vigente"]) == (WHO, None, True)
    updated = _put_exception(
        api, path, motivo="novo", source_id=" outra ", expira_em="2999-12-31T10:00:00Z"
    )
    assert updated.status == 200
    assert updated.json["created"] is False
    new = updated.json["data"]
    assert (new["source_id"], new["motivo"]) == ("outra", "novo")
    assert new["expira_em"] == "2999-12-31T10:00:00Z"
    assert new["criado_em"] == data["criado_em"]
    api.delete(f"/exceptions?path={path}")


@pytest.mark.parametrize(
    ("given", "stored"),
    [
        ("2999-12-31", "3000-01-01T02:59:59Z"),
        ("2999-06-15", "2999-06-16T02:59:59Z"),
        ("2999-12-31T10:00:00", "2999-12-31T10:00:00Z"),
        ("2999-12-31T10:00:00Z", "2999-12-31T10:00:00Z"),
        ("2999-12-31 10:00:00+02:00", "2999-12-31T08:00:00Z"),
    ],
)
def test_the_expiration_forms(api: Api, source: str, given: str, stored: str) -> None:
    resp = _put_exception(api, f"{source}/e", expira_em=given)
    assert resp.status == 201
    assert resp.json["data"]["expira_em"] == stored
    api.delete(f"/exceptions?path={source}/e")


def test_an_invalid_expiration_is_422(api: Api, source: str) -> None:
    resp = _put_exception(api, f"{source}/e", expira_em="ontem")
    assert resp.status == 422
    assert resp.json["title"] == "Dados inválidos"
    assert resp.json["detail"] == "data de expiração inválida: 'ontem'"
    assert _exceptions(api, source)["data"] == []


def test_exception_validation(api: Api, source: str) -> None:
    bad = api.post("/exceptions", {"path": "/abs", "motivo": "m"})
    assert bad.status == 422
    assert bad.json["errors"][0]["field"] == "path"
    assert api.post("/exceptions", {"path": f"{source}/a", "motivo": " "}).status == 422
    assert api.post("/exceptions", {"motivo": "m"}).status == 422
    assert api.post("/exceptions", raw=b"[").status == 400


def test_list_exceptions_digest_filters_and_expired(api: Api, source: str) -> None:
    _put_exception(api, f"{source}/b", motivo="mb")
    _put_exception(api, f"{source}/a", motivo="ma")
    _put_exception(api, f"{source}/c", motivo="vence", expira_em="2000-01-01T00:00:00Z")
    listing = _exceptions(api, source)
    assert [i["path"] for i in listing["data"]] == [f"{source}/a", f"{source}/b"]
    assert all(i["vigente"] and i["source_id"] == source for i in listing["data"])
    meta = listing["meta"]
    assert (meta["count"], meta["active_count"]) == (2, 2)
    assert len(meta["sha256"]) == 64
    full = _exceptions(api, source, "&include_expired=true")
    assert [i["path"] for i in full["data"]] == [
        f"{source}/a",
        f"{source}/b",
        f"{source}/c",
    ]
    assert [i["vigente"] for i in full["data"]] == [True, True, False]
    assert (full["meta"]["count"], full["meta"]["active_count"]) == (3, 2)
    assert full["meta"]["sha256"] == meta["sha256"]
    empty = _exceptions(api, f"{source}-vazia")
    assert empty["data"] == [] and empty["meta"]["count"] == 0


def test_the_exceptions_digest_changes_with_the_content(api: Api, source: str) -> None:
    _put_exception(api, f"{source}/a")
    before = _exceptions(api, source)["meta"]["sha256"]
    _put_exception(api, f"{source}/b")
    after = _exceptions(api, source)["meta"]["sha256"]
    assert before != after
    api.delete(f"/exceptions?path={source}/b")
    assert _exceptions(api, source)["meta"]["sha256"] == before


def test_the_exceptions_global_listing_is_open_to_the_key(
    api: Api, source: str
) -> None:
    _put_exception(api, f"{source}/g")
    resp = api.get("/exceptions", record=False)
    assert resp.status == 200
    assert f"{source}/g" in [i["path"] for i in resp.json["data"]]


def test_delete_exception_then_404_and_422(api: Api, source: str) -> None:
    path = f"{source}/d"
    _put_exception(api, path)
    done = api.delete(f"/exceptions?path={path}")
    assert done.status == 200
    DeletedException.model_validate(done.json)
    assert done.json == {"deleted": True, "path": path}
    missing = api.delete(f"/exceptions?path={path}")
    assert missing.status == 404
    assert missing.json["detail"] == f"Exceção não encontrada: {path}"
    assert api.delete("/exceptions").status == 422
    bad = api.delete("/exceptions?path=/abs")
    assert bad.status == 422 and bad.json["title"] == "Dados inválidos"


# --- importação --------------------------------------------------------------------


def _text(source: str) -> str:
    return (
        "# Motivo do primeiro bloco\n# continua aqui\n"
        f"{source}/a.zip\n{source}/b.zip\n\n"
        f"{source}/sem-comentario/c.zip\n# outro bloco\n{source}/d.zip\n{source}/a.zip\n"
    )


def test_import_the_comment_becomes_the_reason_and_the_import_is_idempotent(
    api: Api, source: str
) -> None:
    body = {"text": _text(source), "motivo": "padrão", "criado_por": WHO}
    resp = api.post("/exceptions/import", {**body, "expira_em": "2999-12-31"})
    assert resp.status == 200
    ImportedExceptions.model_validate(resp.json)
    assert resp.json == {"added": 4, "existing": 0}
    rows = {r["path"]: r for r in _exceptions(api, source)["data"]}
    assert set(rows) == {
        f"{source}/{n}" for n in ("a.zip", "b.zip", "d.zip", "sem-comentario/c.zip")
    }
    assert rows[f"{source}/a.zip"]["motivo"] == "Motivo do primeiro bloco continua aqui"
    assert rows[f"{source}/b.zip"]["motivo"] == "Motivo do primeiro bloco continua aqui"
    assert rows[f"{source}/sem-comentario/c.zip"]["motivo"] == "padrão"
    assert rows[f"{source}/d.zip"]["motivo"] == "outro bloco"
    assert rows[f"{source}/d.zip"]["expira_em"] == "3000-01-01T02:59:59Z"
    assert rows[f"{source}/d.zip"]["criado_por"] == WHO
    again = api.post("/exceptions/import", {"text": _text(source), "motivo": "padrão"})
    assert again.json == {"added": 0, "existing": 4}


def test_import_with_a_forced_source_and_creator(api: Api, source: str) -> None:
    resp = api.post(
        "/exceptions/import",
        {"text": f"{source}/f", "motivo": "m", "source_id": "fixa", "criado_por": WHO},
    )
    assert resp.status == 200 and resp.json == {"added": 1, "existing": 0}
    [row] = _exceptions(api, "fixa", "&include_expired=true")["data"]
    assert (row["path"], row["source_id"], row["criado_por"]) == (
        f"{source}/f",
        "fixa",
        WHO,
    )
    api.delete(f"/exceptions?path={source}/f")


def test_import_with_an_invalid_line_is_422_and_writes_nothing(
    api: Api, source: str
) -> None:
    resp = api.post(
        "/exceptions/import", {"text": f"{source}/ok\n/absoluto\n", "motivo": "m"}
    )
    assert resp.status == 422
    assert resp.json["title"] == "Dados inválidos"
    assert resp.json["detail"].startswith("linha 2: ")
    assert _exceptions(api, source)["data"] == []
    bad = api.post(
        "/exceptions/import", {"text": f"{source}/a", "motivo": "m", "expira_em": "x"}
    )
    assert bad.status == 422
    assert api.post("/exceptions/import", {"text": "", "motivo": "m"}).status == 422
    assert api.post("/exceptions/import", raw=b"[").status == 400
