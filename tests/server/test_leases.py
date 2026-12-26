"""Concessões: prazo, dono pelo par (chave, holder) e vencimento."""

from __future__ import annotations

from quantilica.core.ledger_contract import (
    Lease,
    LeaseListResponse,
    LeaseReleased,
    LeaseResponse,
    Limits,
)
from support import factories
from support.api import Api

from quantilica.runner.ledger import db
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys

NAME = "ingest:stream:fonte-a"


def _acquire(api: Api, name: str = NAME, holder: str = "h1", **extra: object):
    return api.post("/leases", {"name": name, "holder": holder, **extra})


def _stored(db_path: str, name: str = NAME) -> tuple:
    conn = db.connect(db_path)
    try:
        return conn.execute(
            "SELECT holder, key_id, acquired_at, renewed_at, expires_at FROM lease"
            " WHERE name = ?",
            (name,),
        ).fetchone()
    finally:
        conn.close()


def test_acquire_a_free_lease(api: Api) -> None:
    resp = _acquire(api, details={"pid": 1})
    assert resp.status == 200
    LeaseResponse.model_validate(resp.json)
    data = resp.json["data"]
    assert data["name"] == NAME
    assert data["holder"] == "h1"
    assert data["acquired_at"] == data["renewed_at"] == "2026-01-01T00:00:00Z"
    assert data["expires_at"] == "2026-01-01T00:15:00Z"  # padrão de 900 s
    assert data["details"] == {"pid": 1}
    assert "key_id" not in data


def test_acquire_with_ttl_and_the_maximum(api: Api) -> None:
    assert _acquire(api, ttl_seconds=60).json["data"]["expires_at"] == (
        "2026-01-01T00:01:00Z"
    )
    resp = _acquire(api, name="outra", ttl_seconds=7201)
    assert resp.status == 422
    assert resp.problem_type == "validation-error"
    assert resp.json["max_ttl_seconds"] == 7200
    assert resp.json["detail"] == "ttl_seconds=7201 passa do prazo máximo de 7200 s."
    assert _acquire(api, name="max", ttl_seconds=7200).status == 200


def test_ttl_default_never_exceeds_the_maximum(db_path: str, key_a: str) -> None:
    limits = Limits(lease_default_s=100, lease_max_s=100)
    api = Api(LedgerServer(db_path, limits=limits), key_a)
    assert _acquire(api).status == 200


def test_reacquire_by_the_same_owner_renews_and_keeps_acquired_at(
    api: Api, clock: ManualClock
) -> None:
    _acquire(api)
    clock.advance(minutes=5)
    data = _acquire(api, ttl_seconds=100).json["data"]
    assert data["acquired_at"] == "2026-01-01T00:00:00Z"
    assert data["renewed_at"] == "2026-01-01T00:05:00Z"
    assert data["expires_at"] == "2026-01-01T00:06:40Z"


def test_reacquire_after_expiry_resets_acquired_at(
    api: Api, clock: ManualClock
) -> None:
    _acquire(api, ttl_seconds=10)
    clock.advance(seconds=10)  # vence no instante do prazo
    data = _acquire(api).json["data"]
    assert data["acquired_at"] == "2026-01-01T00:00:10Z"


def test_other_holder_gets_409_with_the_lease_in_the_body(api: Api) -> None:
    _acquire(api, holder="h1")
    resp = _acquire(api, holder="h2")
    assert resp.status == 409
    assert resp.problem_type == "conflict"
    body = resp.json
    assert body["lease"]["holder"] == "h1"
    assert "key_id" not in body["lease"]
    assert body["detail"] == (
        "A concessão 'ingest:stream:fonte-a' está com 'h1' até "
        "2026-01-01T00:15:00+00:00."
    )
    Lease.model_validate(body["lease"])


def test_expired_lease_can_be_taken_by_other_key(
    server: LedgerServer, api: Api, key_b: str, clock: ManualClock, db_path: str
) -> None:
    other = Api(server, key_b)
    _acquire(api, name="livre", holder="h1", ttl_seconds=30)
    assert _acquire(other, name="livre", holder="h2").status == 409
    clock.advance(seconds=31)
    resp = _acquire(other, name="livre", holder="h2")
    assert resp.status == 200
    assert resp.json["data"]["holder"] == "h2"
    assert _stored(db_path, "livre")[1] == key_b.split(".")[1]


def test_lease_owner_comes_from_key(
    server: LedgerServer, api: Api, key_a: str, key_b: str, db_path: str
) -> None:
    """Chave A adquire com h1; a chave B com o mesmo holder é outro dono."""
    other = Api(server, key_b)
    assert _acquire(api, name="livre", holder="h1").status == 200
    assert _stored(db_path, "livre")[1] == key_a.split(".")[1]
    for call in (
        lambda: _acquire(other, name="livre", holder="h1"),
        lambda: other.put("/leases/livre", {"holder": "h1"}),
    ):
        resp = call()
        assert resp.status == 409
        assert "key_id" not in resp.raw.decode()
    released = other.delete("/leases/livre?holder=h1")
    assert released.status == 409
    assert _stored(db_path, "livre")[1] == key_a.split(".")[1]


def test_take_over_of_dead_process_requires_same_key(
    server: LedgerServer, api: Api, key_b: str
) -> None:
    _acquire(api, name="livre", holder="morto")
    # a outra chave não consegue soltar a concessão do processo morto
    other = Api(server, key_b)
    assert other.delete("/leases/livre?holder=morto").status == 409
    # a mesma chave solta e adquire
    assert api.delete("/leases/livre?holder=morto").json["released"] is True
    assert _acquire(api, name="livre", holder="novo").status == 200


# --- renovar -------------------------------------------------------------------


def test_renew_extends_the_deadline(api: Api, clock: ManualClock) -> None:
    _acquire(api)
    clock.advance(minutes=1)
    resp = api.put(f"/leases/{NAME}", {"holder": "h1", "ttl_seconds": 120})
    assert resp.status == 200
    data = resp.json["data"]
    assert data["acquired_at"] == "2026-01-01T00:00:00Z"
    assert data["renewed_at"] == "2026-01-01T00:01:00Z"
    assert data["expires_at"] == "2026-01-01T00:03:00Z"


def test_renew_of_expired_untaken_lease_works(api: Api, clock: ManualClock) -> None:
    _acquire(api, ttl_seconds=10)
    clock.advance(minutes=10)
    resp = api.put(f"/leases/{NAME}", {"holder": "h1"})
    assert resp.status == 200
    assert resp.json["data"]["expires_at"] == "2026-01-01T00:25:00Z"


def test_renew_unknown_is_404(api: Api) -> None:
    resp = api.put("/leases/nada", {"holder": "h1"})
    assert resp.status == 404
    assert resp.problem_type == "not-found"
    assert resp.json["detail"] == "Não há concessão 'nada' (ela pode ter sido solta)."


def test_renew_of_another_holder_is_409(api: Api) -> None:
    _acquire(api, holder="h1")
    resp = api.put(f"/leases/{NAME}", {"holder": "h2"})
    assert resp.status == 409
    assert resp.json["detail"] == (
        "A concessão 'ingest:stream:fonte-a' está com 'h1', não com 'h2'."
    )
    assert resp.json["lease"]["holder"] == "h1"


def test_renew_ttl_over_the_maximum_is_422(api: Api) -> None:
    _acquire(api)
    resp = api.put(f"/leases/{NAME}", {"holder": "h1", "ttl_seconds": 99999})
    assert resp.status == 422
    assert resp.json["max_ttl_seconds"] == 7200


def test_lease_names_with_slashes_in_the_path(api: Api) -> None:
    name = "ingest:finalize:fonte-a/x y"
    assert _acquire(api, name="ingest:stream:fonte-a").status == 200
    assert api.post("/leases", {"name": name, "holder": "h"}).status == 403
    # com a chave certa em outra regra de nome (qualquer nome fora do padrão passa)
    assert _acquire(api, name="a/b/c").status == 200
    assert api.put("/leases/a/b/c", {"holder": "h1"}).status == 200
    assert api.delete("/leases/a%2Fb%2Fc?holder=h1").json == {
        "released": True,
        "name": "a/b/c",
    }


# --- soltar --------------------------------------------------------------------


def test_release_by_the_owner(api: Api, db_path: str) -> None:
    _acquire(api)
    resp = api.delete(f"/leases/{NAME}?holder=h1")
    assert resp.status == 200
    LeaseReleased.model_validate(resp.json)
    assert resp.json == {"released": True, "name": NAME}
    assert _stored(db_path) is None


def test_release_of_unknown_is_released_false(api: Api) -> None:
    assert api.delete("/leases/nada?holder=h1").json == {
        "released": False,
        "name": "nada",
    }


def test_release_of_active_lease_of_another_holder_is_409(api: Api) -> None:
    _acquire(api, holder="h1")
    assert api.delete(f"/leases/{NAME}?holder=h2").status == 409


def test_release_of_expired_foreign_lease_returns_false(
    api: Api, clock: ManualClock, db_path: str
) -> None:
    _acquire(api, holder="h1", ttl_seconds=10)
    clock.advance(seconds=11)
    resp = api.delete(f"/leases/{NAME}?holder=h2")
    assert resp.status == 200
    assert resp.json["released"] is False
    assert _stored(db_path) is not None  # a linha continua; só não é de h2


def test_release_requires_holder(api: Api) -> None:
    assert api.delete(f"/leases/{NAME}").status == 422
    assert api.delete(f"/leases/{NAME}?holder=").status == 422


# --- listar --------------------------------------------------------------------


def test_list_only_active_or_all(api: Api, clock: ManualClock) -> None:
    _acquire(api, name="b", ttl_seconds=10)
    _acquire(api, name="a", ttl_seconds=100)
    _acquire(api, name="c", ttl_seconds=100)
    clock.advance(seconds=50)
    active = api.get("/leases")
    LeaseListResponse.model_validate(active.json)
    assert [lease["name"] for lease in active.json["data"]] == ["a", "c"]
    everything = api.get("/leases?all=true")
    assert [lease["name"] for lease in everything.json["data"]] == ["a", "b", "c"]


def test_list_at_the_exact_deadline_is_expired(api: Api, clock: ManualClock) -> None:
    _acquire(api, name="a", ttl_seconds=10)
    clock.advance(seconds=10)
    assert api.get("/leases").json == {"data": []}


# --- autorização pelo nome -------------------------------------------------------


def test_lease_names_follow_the_authorization_rule(
    server: LedgerServer, key_a: str, key_b: str
) -> None:
    a = Api(server, key_a)
    assert _acquire(a, name="ingest:stream:fonte-b").status == 403
    assert _acquire(a, name="ingest:stream:all").status == 200
    assert _acquire(a, name="ingest:finalize:fonte-a").status == 200
    assert _acquire(a, name="lake:build:fonte-a").status == 403
    assert a.put("/leases/ingest:stream:fonte-b", {"holder": "h"}).status == 403
    assert a.delete("/leases/ingest:stream:fonte-b?holder=h").status == 403
    assert _acquire(a, name="qualquer-outro").status == 200


def test_acquire_nul_in_name_is_422(api: Api) -> None:
    assert _acquire(api, name="a\x00b").status == 422


def test_seeded_lease_is_visible(api: Api, db_path: str, key_a: str) -> None:
    conn = db.connect(db_path)
    factories.seed_lease(
        conn,
        name="semeada",
        key_id=key_a.split(".")[1],
        acquired_at="2026-01-01T00:00:00.000000Z",
        expires_at="2026-01-01T00:30:00.000000Z",
    )
    conn.close()
    assert [x["name"] for x in api.get("/leases").json["data"]] == ["semeada"]


def test_revoked_key_cannot_use_leases(
    api: Api, db_path: str, key_a: str, clock: ManualClock
) -> None:
    HostKeys(db_path, clock=clock).revoke(key_a.split(".")[1])
    assert _acquire(api).status == 403


def test_query_and_path_422_use_the_framework_title_and_types(api: Api) -> None:
    resp = api.get("/leases?all=xyz")
    assert resp.status == 422
    assert resp.json["title"] == "Erro de validação"
    assert resp.json["detail"] == "Um ou mais parâmetros da requisição são inválidos."
    empty = api.delete(f"/leases/{NAME}?holder=")
    assert empty.json["title"] == "Erro de validação"
    assert empty.json["errors"][0]["type"] == "string_too_short"
    assert empty.json["errors"][0]["msg"] == "String should have at least 1 character"
    long = api.delete(f"/leases/{NAME}?holder=" + "x" * 257)
    assert long.json["errors"][0]["type"] == "string_too_long"
    # O 422 de corpo continua com o título do portal para os dados.
    body = _acquire(api, name="outra", ttl_seconds=7201)
    assert body.json["title"] == "Dados inválidos"


def test_delete_validates_the_query_before_the_nul_of_the_name(api: Api) -> None:
    resp = api.delete("/leases/a%00b?holder=")
    assert resp.status == 422
    assert resp.json["title"] == "Erro de validação"
    assert resp.json["errors"][0]["loc"] == ["query", "holder"]


def test_delete_nul_in_name_comes_before_nul_in_holder(api: Api) -> None:
    resp = api.delete("/leases/a%00b?holder=c%00d")
    assert resp.status == 422
    assert resp.json["detail"].startswith("name:")
    assert api.delete("/leases/ok?holder=c%00d").json["detail"].startswith("holder:")


def test_renew_validates_the_body_before_the_nul_of_the_name(api: Api) -> None:
    resp = api.put("/leases/a%00b", {})
    assert resp.status == 422
    assert "holder" in resp.json["detail"]
    nul = api.put("/leases/a%00b", {"holder": "h"})
    assert nul.status == 422
    assert nul.json["detail"].startswith("name:")
