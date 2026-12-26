"""Validação: o corpus de pedidos inválidos (corpo e query), 404, 405 e credenciais.

O corpus está em ``golden_requests.json``. Cada caso diz o status e o que o corpo do
erro precisa apontar (``errors[].index`` e ``field`` no corpo, ``loc`` e ``type`` na
query). Sob o alvo ``both`` o resto da resposta (título, detalhe, ordem) é comparado
entre os alvos por ``normalize.py``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from quantilica.core.ledger_contract import ProblemDetails

from .api import Api
from .data import item, uid

CORPUS = json.loads((Path(__file__).parent / "golden_requests.json").read_text())

QUERY_DETAIL = "Um ou mais parâmetros da requisição são inválidos."


def _expand(value: Any, source: str) -> Any:
    """Troca os marcadores do corpus por valores do teste."""
    if isinstance(value, dict):
        if set(value) == {"$item"}:
            entry = item(source, "v.csv", "v")
            entry.update(_expand(value["$item"], source))
            return entry
        return {k: _expand(v, source) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand(v, source) for v in value]
    if isinstance(value, str):
        value = value.replace("$source", source).replace("$uuid", uid())
        value = value.replace("$sha", "a" * 64).replace(
            "$path", f"{source}/dados/x.csv"
        )
        for size in (129, 2001, 4097):
            value = value.replace(f"$long{size}", "x" * size)
    return value


def _send(api: Api, case: dict[str, Any], source: str):
    path = _expand(case["path"], source)
    options: dict[str, Any] = {}
    if "prefix" in case:
        options["prefix"] = case["prefix"]
    if "raw" in case:
        options["raw"] = case["raw"].encode()
        return api.call(case["method"], path, **options)
    return api.call(case["method"], path, _expand(case.get("json"), source), **options)


def _cases(group: str) -> list[Any]:
    return [pytest.param(c, id=c["name"]) for c in CORPUS[group]]


def _known_divergence(
    request: pytest.FixtureRequest, target: str, case: dict[str, Any], resp: Any
) -> bool:
    """Caso em que o portal difere de propósito (``divergence`` no corpus).

    O motivo fica no corpus. No alvo por URL só se confere o que o portal faz hoje;
    a comparação entre alvos é dispensada para o caso.
    """
    divergence = case.get("divergence")
    if divergence is None:
        return False
    request.node.add_marker(pytest.mark.known_divergence(divergence["motivo"]))
    if target == "url":
        assert resp.status == divergence["portal_status"]
        if "portal_allow" in divergence:
            assert resp.headers["Allow"] == divergence["portal_allow"]
        return True
    return False


@pytest.mark.parametrize("case", _cases("bodies"))
def test_invalid_body(api: Api, source: str, case: dict[str, Any]) -> None:
    resp = _send(api, case, source)
    assert resp.status == case["status"], resp.raw
    problem = ProblemDetails.model_validate(resp.json)
    assert resp.headers["Content-Type"] == "application/problem+json"
    assert problem.status == case["status"]
    if case["status"] == 400:
        assert resp.problem_type == "bad-request"
        return
    assert resp.problem_type == "validation-error"
    errors = resp.json.get("errors", [])
    if "fields" in case:
        assert {e["field"] for e in errors} == set(case["fields"])
        assert all("index" not in e for e in errors)
    for expected in case.get("errors", []):
        assert any(
            e.get("index") == expected["index"] and e["field"] == expected["field"]
            for e in errors
        ), (expected, errors)


@pytest.mark.parametrize("case", _cases("queries"))
def test_invalid_query(
    request: pytest.FixtureRequest,
    api: Api,
    target: str,
    source: str,
    case: dict[str, Any],
) -> None:
    resp = _send(api, case, source)
    if _known_divergence(request, target, case, resp):
        return
    assert resp.status == case["status"], resp.raw
    ProblemDetails.model_validate(resp.json)
    assert resp.problem_type == "validation-error"
    if "detail" in case:
        assert resp.json["detail"] == case["detail"]
        assert "errors" not in resp.json
    errors = resp.json.get("errors", [])
    for expected in case.get("errors", []):
        assert any(
            e["loc"] == expected["loc"]
            and ("type" not in expected or e["type"] == expected["type"])
            for e in errors
        ), (expected, errors)
    if errors:
        assert resp.json["detail"] == QUERY_DETAIL
        assert set(errors[0]) == {"loc", "msg", "type"}


@pytest.mark.parametrize("case", _cases("routes"))
def test_unknown_route_and_method(
    request: pytest.FixtureRequest,
    api: Api,
    target: str,
    source: str,
    case: dict[str, Any],
) -> None:
    resp = _send(api, case, source)
    if _known_divergence(request, target, case, resp):
        return
    assert resp.status == case["status"]
    assert resp.problem_type == case["problem"]
    if "allow" in case:
        assert resp.headers["Allow"] == case["allow"]
    ProblemDetails.model_validate(resp.json)
    assert resp.json["instance"].endswith(case["path"])


def test_routing_comes_before_authentication(api: Api) -> None:
    assert api.get("/nao-existe", key=None).status == 404
    assert api.delete("/runs", key=None).status == 405


def test_authentication_comes_before_query_validation(api: Api) -> None:
    assert api.get("/leases?all=talvez", key=None).status == 401


def test_missing_credential_is_401(api: Api) -> None:
    resp = api.get("/leases", key=None)
    assert resp.status == 401
    assert resp.problem_type == "unauthorized"
    assert resp.json["title"] == "Não autorizado"
    assert resp.json["detail"] == "Header de autorização ausente."


def test_wrong_credential_is_403(api: Api) -> None:
    resp = api.get("/leases", key="qrk1.00000000.segredo-que-nao-existe")
    assert resp.status == 403
    assert resp.problem_type == "forbidden"
    assert resp.json["title"] == "Acesso negado"
    assert resp.json["detail"] == "Chave de API administrativa inválida."


@pytest.mark.embedded_only
def test_known_divergence_401_carries_www_authenticate(api: Api) -> None:
    """Divergência conhecida: o portal responde 401 sem ``WWW-Authenticate``.

    O servidor embutido o envia (RFC 9110, seção 11.6.1); o cliente do ledger não o
    lê. ``normalize.py`` não compara esse cabeçalho.
    """
    assert api.get("/leases", key=None).headers["WWW-Authenticate"] == "Bearer"


@pytest.mark.known_divergence(
    "o portal com o core antigo responde 500 (OverflowError no validador); o embutido, 422"
)
@pytest.mark.parametrize(
    "value", ["0001-01-01T00:00:00+05:00", "9999-12-31T23:00:00-05:00"]
)
def test_date_with_offset_past_the_limits_is_422(
    api: Api, target: str, source: str, value: str
) -> None:
    resp = api.post(
        "/batch", {"items": [item(source, "x.csv", "x", last_modified=value)]}
    )
    if target == "url":
        assert resp.status in (422, 500)
        return
    assert resp.status == 422, resp.raw
    assert resp.problem_type == "validation-error"
    assert resp.json["errors"][0]["index"] == 0
