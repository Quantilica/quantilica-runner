"""Concessões com prazo: adquirir, readquirir, renovar, soltar, vencer e listar."""

from __future__ import annotations

import time
from typing import Any

import pytest
from quantilica.core.ledger_contract import (
    LeaseListResponse,
    LeaseReleased,
    LeaseResponse,
)

from .api import Api


@pytest.fixture
def name(source: str) -> str:
    return f"ingest:stream:{source}"


def _acquire(api: Api, name: str, holder: str, ttl: int | None = 30, **extra: Any):
    body: dict[str, Any] = {"name": name, "holder": holder, **extra}
    if ttl is not None:
        body["ttl_seconds"] = ttl
    return api.post("/leases", body)


def _mine(api: Api, name: str, *, all_: bool = False) -> list[dict[str, Any]]:
    """As concessões do nome, de uma listagem global (que fica fora da comparação)."""
    resp = api.get("/leases?all=true" if all_ else "/leases", record=False)
    assert resp.status == 200
    LeaseListResponse.model_validate(resp.json)
    return [lease for lease in resp.json["data"] if lease["name"] == name]


def test_acquire_returns_the_lease_with_the_fields_of_the_contract(
    api: Api, name: str
) -> None:
    resp = _acquire(api, name, "a", 30, details={"pid": 7})
    assert resp.status == 200
    LeaseResponse.model_validate(resp.json)
    data = resp.json["data"]
    assert (data["name"], data["holder"], data["details"]) == (name, "a", {"pid": 7})
    assert data["acquired_at"] == data["renewed_at"]
    assert data["acquired_at"] < data["expires_at"]
    assert set(data) == {
        "name",
        "holder",
        "acquired_at",
        "renewed_at",
        "expires_at",
        "details",
    }


def test_acquire_without_ttl_uses_the_default_and_details_are_optional(
    api: Api, name: str
) -> None:
    resp = _acquire(api, name, "a", None)
    assert resp.status == 200
    assert resp.json["data"]["details"] is None
    assert resp.json["data"]["expires_at"] > resp.json["data"]["acquired_at"]


def test_acquire_again_by_the_same_holder_renews_and_keeps_acquired_at(
    api: Api, name: str
) -> None:
    first = _acquire(api, name, "a", 30).json["data"]
    again = _acquire(api, name, "a", 600)
    assert again.status == 200
    data = again.json["data"]
    assert data["holder"] == "a" and data["acquired_at"] == first["acquired_at"]
    assert data["expires_at"] > first["expires_at"]


def test_acquire_held_by_another_holder_is_409_with_the_lease(
    api: Api, name: str
) -> None:
    _acquire(api, name, "a", 30)
    resp = _acquire(api, name, "b", 30)
    assert resp.status == 409
    assert resp.problem_type == "conflict"
    assert resp.json["lease"]["holder"] == "a"
    assert resp.json["lease"]["name"] == name
    assert "details" in resp.json["lease"]
    assert [lease["holder"] for lease in _mine(api, name)] == ["a"]


def test_the_name_may_contain_slashes_and_colons(api: Api, source: str) -> None:
    name = f"outro/{source}/a:b"
    assert _acquire(api, name, "a").status == 200
    assert api.put(f"/leases/{name}", {"holder": "a", "ttl_seconds": 60}).status == 200
    assert api.delete(f"/leases/{name}?holder=a").json["released"] is True


@pytest.mark.parametrize("ttl", [0, -5, 7201, 10**6])
def test_acquire_with_an_invalid_ttl_is_422(api: Api, name: str, ttl: int) -> None:
    resp = _acquire(api, name, "a", ttl)
    assert resp.status == 422
    assert _mine(api, name) == []


def test_acquire_ttl_above_the_maximum_names_the_limit(api: Api, name: str) -> None:
    resp = _acquire(api, name, "a", 7201)
    assert resp.status == 422
    assert resp.json["status"] == 422
    assert "7200" in resp.raw.decode()


def test_acquire_accepts_the_maximum_ttl(api: Api, name: str) -> None:
    assert _acquire(api, name, "a", 7200).status == 200


@pytest.mark.parametrize(
    "body",
    [
        {"holder": "a"},
        {"name": "x"},
        {"name": "", "holder": "a"},
        {"name": "x", "holder": ""},
        {"name": "x" * 257, "holder": "a"},
        {"name": "x", "holder": "h" * 257},
        {"name": "x", "holder": "a", "extra": 1},
        {"name": "x", "holder": "a", "details": [1]},
    ],
)
def test_acquire_validation_is_422(api: Api, body: dict[str, Any]) -> None:
    resp = api.post("/leases", body)
    assert resp.status == 422
    assert resp.json["title"]


def test_acquire_with_a_broken_body_is_400(api: Api) -> None:
    assert api.post("/leases", raw=b"{").status == 400


def test_renew_extends_the_expiration_of_the_owner(api: Api, name: str) -> None:
    first = _acquire(api, name, "a", 30).json["data"]
    resp = api.put(f"/leases/{name}", {"holder": "a", "ttl_seconds": 900})
    assert resp.status == 200
    LeaseResponse.model_validate(resp.json)
    data = resp.json["data"]
    assert data["acquired_at"] == first["acquired_at"]
    assert data["expires_at"] > first["expires_at"]
    assert data["renewed_at"] >= first["renewed_at"]


def test_renew_with_another_holder_is_409_and_unknown_is_404(
    api: Api, name: str, source: str
) -> None:
    _acquire(api, name, "a", 30)
    other = api.put(f"/leases/{name}", {"holder": "b", "ttl_seconds": 30})
    assert other.status == 409
    assert other.problem_type == "conflict"
    assert other.json["lease"]["holder"] == "a"
    missing = api.put(f"/leases/ingest:finalize:{source}", {"holder": "a"})
    assert missing.status == 404
    assert missing.problem_type == "not-found"


def test_renew_validation(api: Api, name: str) -> None:
    assert api.put(f"/leases/{name}", {"ttl_seconds": 30}).status == 422
    assert api.put(f"/leases/{name}", {"holder": "a", "ttl_seconds": 0}).status == 422
    assert (
        api.put(f"/leases/{name}", {"holder": "a", "ttl_seconds": 9999}).status == 422
    )
    assert api.put(f"/leases/{name}", raw=b"{").status == 400


def test_release_is_idempotent_and_only_the_owner_releases(api: Api, name: str) -> None:
    _acquire(api, name, "a", 30)
    denied = api.delete(f"/leases/{name}?holder=b")
    assert denied.status == 409
    assert denied.json["lease"]["holder"] == "a"
    done = api.delete(f"/leases/{name}?holder=a")
    assert done.status == 200
    LeaseReleased.model_validate(done.json)
    assert done.json == {"released": True, "name": name}
    again = api.delete(f"/leases/{name}?holder=a")
    assert again.status == 200
    assert again.json == {"released": False, "name": name}
    assert _mine(api, name, all_=True) == []


def test_release_needs_the_holder_in_the_query(api: Api, name: str) -> None:
    resp = api.delete(f"/leases/{name}")
    assert resp.status == 422
    assert resp.json["errors"][0]["loc"] == ["query", "holder"]
    assert api.delete(f"/leases/{name}?holder=").status == 422


def test_a_released_name_can_be_taken_by_another_holder(api: Api, name: str) -> None:
    _acquire(api, name, "a", 30)
    api.delete(f"/leases/{name}?holder=a")
    taken = _acquire(api, name, "b", 30)
    assert taken.status == 200 and taken.json["data"]["holder"] == "b"


def test_list_shows_the_active_leases_and_all_shows_the_same_when_none_expired(
    api: Api, name: str
) -> None:
    _acquire(api, name, "a", 30, details={"x": 1})
    [active] = _mine(api, name)
    [everything] = _mine(api, name, all_=True)
    assert active == everything
    assert active["holder"] == "a" and active["details"] == {"x": 1}


def test_list_validation(api: Api) -> None:
    resp = api.get("/leases?all=talvez")
    assert resp.status == 422
    assert resp.json["errors"][0]["loc"] == ["query", "all"]


def test_a_second_name_is_independent(api: Api, name: str, source: str) -> None:
    _acquire(api, name, "a", 30)
    other = f"ingest:finalize:{source}"
    assert _acquire(api, other, "b", 30).status == 200
    assert len(_mine(api, other)) == 1


# --- prazo real (dorme): fora da corrida padrão ----------------------------------


@pytest.mark.slow
def test_an_expired_lease_leaves_the_list_but_stays_in_all_and_can_be_taken(
    api: Api, name: str
) -> None:
    _acquire(api, name, "morto", 1)
    time.sleep(2.2)
    assert _mine(api, name) == []
    [kept] = _mine(api, name, all_=True)
    assert kept["holder"] == "morto"
    taken = _acquire(api, name, "vivo", 30)
    assert taken.status == 200 and taken.json["data"]["holder"] == "vivo"
    # o dono antigo perdeu o direito: não renova nem solta a concessão nova
    renewed = api.put(f"/leases/{name}", {"holder": "morto", "ttl_seconds": 30})
    assert renewed.status == 409 and renewed.json["lease"]["holder"] == "vivo"
    assert api.delete(f"/leases/{name}?holder=morto").status == 409
    assert api.delete(f"/leases/{name}?holder=vivo").json["released"] is True


@pytest.mark.slow
def test_acquire_by_the_same_holder_after_expiry_starts_a_new_acquisition(
    api: Api, name: str
) -> None:
    first = _acquire(api, name, "a", 1).json["data"]
    time.sleep(2.2)
    again = _acquire(api, name, "a", 30).json["data"]
    assert again["acquired_at"] > first["acquired_at"]


@pytest.mark.slow
def test_releasing_an_expired_lease_of_another_holder_has_nothing_to_release(
    api: Api, name: str
) -> None:
    _acquire(api, name, "a", 1)
    time.sleep(2.2)
    resp = api.delete(f"/leases/{name}?holder=b")
    assert resp.status == 200
    assert resp.json == {"released": False, "name": name}


@pytest.mark.slow
def test_renewing_an_expired_lease_nobody_took_works(api: Api, name: str) -> None:
    _acquire(api, name, "a", 1)
    time.sleep(2.2)
    resp = api.put(f"/leases/{name}", {"holder": "a", "ttl_seconds": 30})
    assert resp.status == 200
    assert [lease["holder"] for lease in _mine(api, name)] == ["a"]
