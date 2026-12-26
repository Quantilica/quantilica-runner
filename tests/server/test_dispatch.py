"""Despacho: rotas, 404, 405, autenticação, query, corpo e 501."""

from __future__ import annotations

import json
import sqlite3
import uuid

import pytest
from quantilica.core.ledger_contract import (
    CurrentManyQuery,
    Limits,
    ProblemDetails,
    RunPath,
)
from support.api import PROBLEM_BASE, Api

from quantilica.runner.ledger import entry
from quantilica.runner.ledger.auth import Route
from quantilica.runner.ledger.dispatch import (
    ROUTE_TABLE,
    ExtraRoute,
    LedgerServer,
)
from quantilica.runner.ledger.entry import Request, Response


def test_table_has_the_25_routes_once() -> None:
    assert sorted(int(r[0]) for r in ROUTE_TABLE) == list(range(1, 26))
    assert len({(r[1], r[2]) for r in ROUTE_TABLE}) == 25
    assert {r[0] for r in ROUTE_TABLE} == set(Route)


def test_problem_body_is_valid_problem_details(api: Api) -> None:
    resp = api.get("/nao-existe")
    assert resp.status == 404
    model = ProblemDetails.model_validate(resp.json)
    assert model.type_suffix == "not-found"
    assert model.instance == "/api/v2/admin/ingest/nao-existe"


def test_unknown_route_is_404_problem(api: Api) -> None:
    resp = api.get("/nao-existe")
    assert resp.status == 404
    assert resp.problem_type == "not-found"


def test_unknown_route_outside_the_prefix_is_404(api: Api) -> None:
    resp = api.get("/runs", prefix="/outro")
    assert resp.status == 404
    assert resp.problem_type == "not-found"


def test_wrong_method_is_405_with_allow(api: Api) -> None:
    resp = api.delete("/runs")
    assert resp.status == 405
    assert resp.problem_type == "method-not-allowed"
    assert resp.headers["Allow"] == "POST"
    resp = api.post("/leases/x")
    assert resp.headers["Allow"] == "DELETE, PUT"


def test_routing_comes_before_authentication(api: Api) -> None:
    assert api.get("/nao-existe", key=None).status == 404
    assert api.delete("/runs", key=None).status == 405


def test_no_credential_is_401_and_bad_one_is_403(api: Api) -> None:
    resp = api.get("/leases", key=None)
    assert resp.status == 401
    assert resp.problem_type == "unauthorized"
    assert resp.headers["WWW-Authenticate"] == "Bearer"
    assert resp.json["title"] == "Não autorizado"
    assert resp.json["detail"] == "Header de autorização ausente."
    bad = api.get("/leases", key="qrk1.00000000.segredo")
    assert bad.status == 403
    assert bad.problem_type == "forbidden"
    assert bad.json["title"] == "Acesso negado"
    assert bad.json["detail"] == "Chave de API administrativa inválida."


def test_no_keys_registered_is_503(db_path: str) -> None:
    server = LedgerServer(db_path)
    status, headers, body = server.handle("GET", "/api/v2/admin/ingest/leases", {})
    assert status == 503
    assert json.loads(body)["type"] == PROBLEM_BASE + "admin-api-not-configured"
    assert "Retry-After" not in headers
    problem = json.loads(body)
    assert problem["title"] == "API administrativa indisponível"
    assert problem["detail"] == (
        "Rotas administrativas da API estão desabilitadas: "
        "chave de administração não configurada."
    )


def test_authentication_comes_before_query_validation(api: Api) -> None:
    resp = api.get("/leases?all=talvez", key=None)
    assert resp.status == 401


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/batch/plan"),
        ("POST", "/batch"),
        ("POST", "/plan/lookup"),
        ("GET", "/plan"),
        ("GET", "/current?sources=a"),
        ("GET", "/orphans"),
        ("GET", "/exclusions"),
        ("PUT", "/exclusions/path"),
        ("GET", "/exceptions"),
        ("POST", "/exceptions/import"),
    ],
)
def test_routes_of_later_packages_answer_501(api: Api, method: str, path: str) -> None:
    resp = api.call(method, path, {})
    assert resp.status == 501
    assert resp.problem_type == "not-implemented"


# --- query e caminho ---------------------------------------------------------


def test_invalid_query_is_422_with_loc_and_type(api: Api) -> None:
    resp = api.get("/leases?all=talvez")
    assert resp.status == 422
    body = resp.json
    assert resp.problem_type == "validation-error"
    assert body["detail"] == entry.QUERY_DETAIL
    assert body["errors"][0]["loc"] == ["query", "all"]
    assert set(body["errors"][0]) == {"loc", "msg", "type"}
    ProblemDetails.model_validate(body)


def test_invalid_run_uid_in_path_is_422(api: Api) -> None:
    resp = api.get("/runs/nao-e-uuid")
    assert resp.status == 422
    assert resp.json["errors"][0]["loc"] == ["path", "run_uid"]


def test_nul_in_a_parameter_uses_the_data_error_format(api: Api) -> None:
    resp = api.delete("/leases/nome?holder=a%00b")
    assert resp.status == 422
    body = resp.json
    assert "errors" not in body
    assert body["detail"] == "holder: não pode conter o caractere NUL (\\x00)."


def test_missing_required_query_parameter(api: Api) -> None:
    resp = api.delete("/leases/nome")
    assert resp.status == 422
    assert resp.json["errors"][0]["loc"] == ["query", "holder"]
    assert resp.json["errors"][0]["type"] == "missing"


def test_parse_params_models_of_the_contract() -> None:
    assert entry.parse_params(
        CurrentManyQuery, {"sources": "a,b", "limit": "7"}
    ).source_names == ["a", "b"]
    with pytest.raises(Exception) as info:
        entry.parse_params(CurrentManyQuery, {"sources": ",", "limit": "0"})
    errors = info.value.extra["errors"]  # type: ignore[attr-defined]
    assert {e["loc"][1] for e in errors} == {"sources", "limit"}
    uid = uuid.uuid4()
    assert (
        entry.parse_params(RunPath, {"run_uid": str(uid)}, where="path").run_uid == uid
    )


# --- corpo -------------------------------------------------------------------


def test_malformed_json_is_400(api: Api) -> None:
    resp = api.post("/runs", raw=b"{nao e json")
    assert resp.status == 400
    assert resp.problem_type == "bad-request"
    assert resp.json["detail"] == "JSON malformado."


def test_empty_body_is_400(api: Api) -> None:
    assert api.post("/runs").status == 400


def test_body_over_the_limit_is_413(db_path: str, key_a: str) -> None:
    server = LedgerServer(db_path, limits=Limits(batch_max_payload_bytes=64))
    api = Api(server, key_a)
    resp = api.post("/runs", raw=b" " * 65)
    assert resp.status == 413
    assert resp.problem_type == "payload-too-large"
    assert (
        resp.json["detail"]
        == "O corpo excede o limite de 64 bytes para POST /ingest/runs."
    )


def test_non_object_body_is_422_at_the_body_root(api: Api) -> None:
    resp = api.post("/runs", raw=b"[1, 2]")
    assert resp.status == 422
    assert resp.json["detail"].startswith("1 problema(s); primeiro: (corpo):")


def test_invalid_field_is_422_with_errors(api: Api) -> None:
    resp = api.post("/runs", {"run_uid": "x", "fetcher": "", "command": "c"})
    assert resp.status == 422
    fields = {e["field"] for e in resp.json["errors"]}
    assert fields == {"run_uid", "fetcher"}
    assert all("index" not in e for e in resp.json["errors"])


# --- itens (usados pelo lote) --------------------------------------------------


def _items_route(db_path: str, maximum: int) -> LedgerServer:
    from quantilica.core.ledger_contract import PlanItem

    def handler(conn: sqlite3.Connection, caller, request: Request) -> Response:  # noqa: ANN001
        items = entry.parse_items(
            entry.read_body(request, "POST /itens"),
            "items",
            PlanItem,
            maximum=maximum,
        )
        return Response(200, {"n": len(items)})

    return LedgerServer(db_path, extra_routes=[ExtraRoute("POST", "/itens", handler)])


@pytest.fixture
def items_api(db_path: str, key_a: str) -> Api:
    return Api(_items_route(db_path, 2), key_a)


SHA = "a" * 64


def test_items_ok(items_api: Api) -> None:
    resp = items_api.post(
        "/itens", {"items": [{"original_path": "a/b.csv", "sha256": SHA}]}
    )
    assert resp.status == 200
    assert resp.json == {"n": 1}


def test_items_wrong_shape_is_400(items_api: Api) -> None:
    assert items_api.post("/itens", {"outro": []}).status == 400
    assert items_api.post("/itens", {"items": []}).status == 400
    assert items_api.post("/itens", {"items": "x"}).status == 400


def test_items_over_the_maximum_is_413_batch_too_large(items_api: Api) -> None:
    item = {"original_path": "a", "sha256": SHA}
    resp = items_api.post("/itens", {"items": [item] * 3})
    assert resp.status == 413
    assert resp.problem_type == "batch-too-large"
    assert resp.json["limit"] == 2


def test_items_422_points_at_the_index(items_api: Api) -> None:
    good = {"original_path": "a", "sha256": SHA}
    bad = {"original_path": "/abs", "sha256": SHA}
    resp = items_api.post("/itens", {"items": [good, bad]})
    assert resp.status == 422
    assert resp.json["errors"][0]["index"] == 1
    assert "items[1]" in resp.json["detail"]
    assert resp.json["detail"].endswith("Nada foi gravado.")


# --- X-Actor, erros inesperados ------------------------------------------------


def test_unexpected_error_is_500_without_the_exception_text(
    db_path: str, key_a: str
) -> None:
    def boom(conn: sqlite3.Connection, caller, request: Request) -> Response:  # noqa: ANN001
        raise RuntimeError("segredo do servidor")

    api = Api(
        LedgerServer(db_path, extra_routes=[ExtraRoute("GET", "/boom", boom)]), key_a
    )
    resp = api.get("/boom")
    assert resp.status == 500
    assert resp.problem_type == "internal-error"
    assert "segredo" not in resp.raw.decode()


def test_extra_route_sees_the_cleaned_actor(db_path: str, key_a: str) -> None:
    seen: list[str | None] = []

    def spy(conn: sqlite3.Connection, caller, request: Request) -> Response:  # noqa: ANN001
        seen.append(request.actor)
        return Response(200, {"ok": True})

    api = Api(
        LedgerServer(db_path, extra_routes=[ExtraRoute("GET", "/spy", spy)]), key_a
    )
    api.get("/spy", headers={"X-Actor": " dk<script>@ex.com "})
    api.get("/spy")
    assert seen == ["dkscript@ex.com", None]
