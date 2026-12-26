"""Chaves de host (só o servidor embutido): o portal tem uma chave só nesta fase.

Cobre o dono da concessão pela chave, a mesma fonte em duas chaves e a matriz de
autorização, tudo por HTTP. O servidor é montado por ``open_embedded_client`` e
``HostKeys``; a suíte não toca o banco de outro jeito.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx2
import pytest

from quantilica.runner.ledger import HostKeys, open_embedded_client

from .api import Api
from .data import item, sha, uid

pytestmark = [pytest.mark.contract, pytest.mark.embedded_only]

_BASE = "http://ledger.invalid"
Make = Callable[..., Api]


@pytest.fixture
def make(tmp_path: Path):
    """Fábrica de clientes: cada chamada cria uma chave nova no mesmo ledger."""
    emb = open_embedded_client(tmp_path / "ledger.db", tmp_path / "chave")
    keys = HostKeys(str(tmp_path / "ledger.db"), clock=emb.server.clock)
    clients: list[httpx2.Client] = []

    def build(
        name: str,
        *,
        collect: tuple[str, ...] = (),
        convert: tuple[str, ...] = (),
        policy: bool = False,
    ) -> Api:
        secret = keys.create(name, collect=collect, convert=convert, policy=policy)
        client = httpx2.Client(base_url=_BASE, transport=emb.transport, timeout=30.0)
        clients.append(client)
        api = Api(client, secret)
        api.keys = keys  # type: ignore[attr-defined]
        api.secret = secret  # type: ignore[attr-defined]
        return api

    yield build
    for client in clients:
        client.close()


def _lease(api: Api, name: str, holder: str, ttl: int = 60):
    return api.post("/leases", {"name": name, "holder": holder, "ttl_seconds": ttl})


# --- dono da concessão ---------------------------------------------------------------


def test_the_owner_of_a_lease_is_the_key_and_the_holder(
    make: Make, source: str
) -> None:
    one = make("um", collect=(source,))
    two = make("dois", collect=(source,))
    name = f"ingest:stream:{source}"
    assert _lease(one, name, "host:1").status == 200
    # o mesmo texto de holder, em outra chave, é outro dono
    clash = _lease(two, name, "host:1")
    assert clash.status == 409 and clash.json["lease"]["holder"] == "host:1"
    assert "key_id" not in clash.json["lease"]
    assert two.put(f"/leases/{name}", {"holder": "host:1"}).status == 409
    assert two.delete(f"/leases/{name}?holder=host:1").status == 409
    # a chave dona renova e solta
    assert one.put(f"/leases/{name}", {"holder": "host:1"}).status == 200
    assert one.delete(f"/leases/{name}?holder=host:1").json["released"] is True
    assert _lease(two, name, "host:1").status == 200


def test_a_lease_is_not_taken_by_another_key_before_it_expires(
    make: Make, source: str
) -> None:
    one = make("um", collect=(source,))
    two = make("dois", collect=(source,))
    name = f"ingest:finalize:{source}"
    _lease(one, name, "a")
    other = _lease(two, name, "b")
    assert other.status == 409
    assert one.delete(f"/leases/{name}?holder=a").status == 200
    assert _lease(two, name, "b").status == 200


@pytest.mark.slow
def test_a_dead_holder_of_another_key_is_taken_only_after_the_expiry(
    make: Make, source: str
) -> None:
    import time

    one = make("um", collect=(source,))
    two = make("dois", collect=(source,))
    name = f"ingest:stream:{source}"
    _lease(one, name, "morto", ttl=1)
    time.sleep(2.2)
    assert _lease(two, name, "vivo").status == 200
    assert one.put(f"/leases/{name}", {"holder": "morto"}).status == 409


# --- a mesma fonte em duas chaves ----------------------------------------------------


def test_two_keys_may_collect_the_same_source(make: Make, source: str) -> None:
    one = make("um", collect=(source,))
    two = make("dois", collect=(source,))
    a = item(source, "a.csv", "a")
    b = item(source, "b.csv", "b")
    assert one.post("/batch", {"items": [a]}).status == 200
    assert two.post("/batch", {"items": [b]}).status == 200
    paths = [row["path"] for row in one.get(f"/sources/{source}/current").json["data"]]
    assert paths == sorted([a["original_path"], b["original_path"]])
    seen = [row["path"] for row in two.get(f"/sources/{source}/current").json["data"]]
    assert seen == paths


def test_a_revoked_key_loses_access_and_the_other_key_keeps_it(
    make: Make, source: str
) -> None:
    one = make("um", collect=(source,))
    two = make("dois", collect=(source,))
    key_id = one.secret.split(".")[1]  # type: ignore[attr-defined]
    assert one.get("/leases").status == 200
    one.keys.revoke(key_id)  # type: ignore[attr-defined]
    denied = one.get("/leases")
    assert denied.status == 403 and denied.problem_type == "forbidden"
    assert two.get("/leases").status == 200
    assert two.post("/batch", {"items": [item(source, "r.csv", "r")]}).status == 200


# --- matriz de autorização -----------------------------------------------------------


def test_authentication_failures(make: Make) -> None:
    good = make("boa")
    assert good.get("/leases").status == 200
    assert good.get("/leases", key=None).status == 401
    bodies = set()
    for token in ("isto-nao-e-chave", "qrk1.deadbeef.segredo", good.key + "x"):
        resp = good.get("/leases", key=token)
        assert resp.status == 403
        bodies.add(resp.raw)
    assert len(bodies) == 1
    scheme = good.get(
        "/leases", key=None, headers={"Authorization": f"Basic {good.key}"}
    )
    assert scheme.status == 403


POLICY_WRITES: list[tuple[str, str, Any]] = [
    ("PUT", f"/exclusions/sha/{sha('m')}", {"reason": "r"}),
    ("DELETE", f"/exclusions/sha/{sha('m')}", None),
    (
        "PUT",
        "/exclusions/path",
        {"original_path": "a/b", "sha256": sha("m"), "reason": "r"},
    ),
    ("DELETE", f"/exclusions/path?original_path=a/b&sha256={sha('m')}", None),
    ("POST", "/exceptions", {"path": "a/b", "motivo": "m"}),
    ("DELETE", "/exceptions?path=a/b", None),
    ("POST", "/exceptions/import", {"text": "a/b", "motivo": "m"}),
]


@pytest.mark.parametrize(("method", "path", "body"), POLICY_WRITES)
def test_policy_writes_need_the_policy_flag(
    make: Make, method: str, path: str, body: Any
) -> None:
    plain = make("sem-politica", collect=("x",))
    resp = plain.call(method, path, body)
    assert resp.status == 403
    assert resp.problem_type == "forbidden"
    assert resp.json["title"] == "Acesso negado"
    allowed = make("com-politica", policy=True)
    assert allowed.call(method, path, body).status != 403


def test_reads_and_the_plan_are_open_to_any_valid_key(make: Make, source: str) -> None:
    bare = make("vazia")
    for path in (
        "/exclusions",
        "/exceptions",
        "/leases",
        "/plan",
        f"/sources/{source}/plan",
        f"/sources/{source}/current",
        f"/current?sources={source}",
        f"/orphans?source_id={source}",
    ):
        assert bare.get(path).status == 200, path
    assert bare.post("/plan/lookup", {"paths": []}).status == 200
    pair = {"original_path": f"{source}/a.csv", "sha256": sha("a")}
    assert bare.post("/batch/plan", {"items": [pair]}).status == 200
    assert (
        bare.post("/runs", {"run_uid": uid(), "fetcher": "f", "command": "c"}).status
        == 201
    )


def test_batch_only_accepts_the_collect_list_of_the_key(
    make: Make, source: str
) -> None:
    other = f"{source}x"
    key = make("coletora", collect=(source,))
    ok = item(source, "ok.csv", "ok")
    bad = item(other, "bad.csv", "bad")
    resp = key.post("/batch", {"items": [ok, bad]})
    assert resp.status == 403
    assert resp.problem_type == "forbidden"
    assert resp.json["sources"] == [other]
    assert other in resp.json["detail"]
    # nada foi gravado, nem o item permitido
    assert key.get(f"/sources/{source}/current").json["data"] == []
    assert key.post("/batch", {"items": [ok]}).status == 200


def test_the_conversion_list_does_not_grant_collection(make: Make, source: str) -> None:
    convert = make("conversora", convert=(source,))
    assert convert.post("/batch", {"items": [item(source, "c.csv", "c")]}).status == 403


@pytest.mark.parametrize(
    ("name", "allowed"),
    [
        ("ingest:stream:{s}", True),
        ("ingest:finalize:{s}", True),
        ("ingest:stream:{s}-fora", False),
        ("ingest:finalize:{s}-fora", False),
        ("ingest:stream:all", True),
        ("ingest:finalize:all", True),
        ("ingest:stream:", False),
        ("lake:build:{s}", False),
        ("qualquer:{s}", True),
        ("sem-padrao-{s}", True),
    ],
)
def test_the_lease_name_rule(make: Make, source: str, name: str, allowed: bool) -> None:
    key = make("coletora", collect=(source,))
    name = name.format(s=source)
    resp = _lease(key, name, "h")
    assert (resp.status == 200) is allowed, resp.raw
    if not allowed:
        assert resp.status == 403 and resp.problem_type == "forbidden"
        assert key.put(f"/leases/{name}", {"holder": "h"}).status == 403
        assert key.delete(f"/leases/{name}?holder=h").status == 403


def test_the_all_lease_needs_a_non_empty_collect_list(make: Make) -> None:
    empty = make("sem-fontes")
    resp = _lease(empty, "ingest:stream:all", "h")
    assert resp.status == 403
    assert "all" in resp.json["detail"]
    assert _lease(empty, "outro:nome", "h").status == 200


def test_the_conversion_lease_follows_the_conversion_list(
    make: Make, source: str
) -> None:
    conv = make("conversora", convert=(source,))
    assert _lease(conv, f"lake:build:{source}", "h").status == 200
    other = make("coletora", collect=(source,))
    assert _lease(other, f"lake:build:{source}", "h").status == 403


def test_the_unknown_source_is_an_ordinary_name(make: Make) -> None:
    without = make("sem-unknown", collect=("anac",))
    batch = {"items": [item("unknown", "u.csv", "u")]}
    assert without.post("/batch", batch).status == 403
    with_unknown = make("com-unknown", collect=("anac", "unknown"))
    assert with_unknown.post("/batch", batch).status == 200
    for name in ("ingest:stream:all", "ingest:finalize:anac", "ingest:stream:unknown"):
        assert _lease(with_unknown, name, "h").status == 200


# --- dono da execução ----------------------------------------------------------------


def _open_run(api: Api, run_uid: str) -> None:
    resp = api.post("/runs", {"run_uid": run_uid, "fetcher": "f", "command": "c"})
    assert resp.status == 201


def test_a_run_is_closed_only_by_the_key_that_opened_it(make: Make) -> None:
    one = make("um")
    two = make("dois")
    run_uid = uid()
    _open_run(one, run_uid)
    denied = two.patch(f"/runs/{run_uid}", {"status": "success"})
    assert denied.status == 409
    assert denied.problem_type == "conflict"
    assert one.patch(f"/runs/{run_uid}", {"status": "success"}).status == 200
    assert two.get(f"/runs/{run_uid}").status == 200  # a leitura é aberta


def test_a_batch_citing_a_run_of_another_key_is_409(make: Make, source: str) -> None:
    one = make("um", collect=(source,))
    two = make("dois", collect=(source,))
    run_uid = uid()
    _open_run(one, run_uid)
    entry = item(source, "r.csv", "r", run_uid=run_uid)
    denied = two.post("/batch", {"items": [entry]})
    assert denied.status == 409 and denied.problem_type == "conflict"
    assert two.get(f"/sources/{source}/current").json["data"] == []
    assert one.post("/batch", {"items": [entry]}).status == 200


def test_a_batch_opens_a_provisional_run_that_only_its_key_cites(
    make: Make, source: str
) -> None:
    one = make("um", collect=(source,))
    two = make("dois", collect=(source,))
    run_uid = uid()
    assert (
        one.post(
            "/batch", {"items": [item(source, "p.csv", "p", run_uid=run_uid)]}
        ).status
        == 200
    )
    again = two.post("/batch", {"items": [item(source, "q.csv", "q", run_uid=run_uid)]})
    assert again.status == 409


def test_the_scope_of_a_batch_covers_the_version_it_reobserves(
    make: Make, source: str
) -> None:
    owner = make("dona", collect=(source,))
    intruder = make("intrusa", collect=(f"{source}x",))
    entry = item(source, "e.csv", "e", verified=True)
    assert owner.post("/batch", {"items": [entry]}).status == 200
    # a mesma versão, declarada como de outra fonte, não é tocada por uma chave sem a fonte
    other = {**entry, "event_id": uid(), "source_id": f"{source}x"}
    resp = intruder.post("/batch", {"items": [other]})
    assert resp.status == 403
    assert resp.problem_type == "forbidden"
