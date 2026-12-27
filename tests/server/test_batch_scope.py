"""Escopo por fonte na gravação do lote: a chave só toca versões das fontes dela."""

from __future__ import annotations

import sqlite3
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from quantilica.core.ledger_contract import BatchItem, versioned_path
from support import factories
from support.api import Api
from support.factories import sha_of
from support.seeds_batch import seed_overwritten_object

from quantilica.runner.ledger import batch, db
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys

A = sha_of("a")
B = sha_of("b")
EARLY = datetime(2026, 5, 1, tzinfo=UTC)
LATE = datetime(2026, 5, 3, tzinfo=UTC)
PATH_B = "fonte-b/x.csv"


def _item(
    path: str, sha: str, *, source: str = "fonte-a", observed: datetime = EARLY, **extra
) -> dict[str, Any]:
    return {
        "event_id": str(uuid.uuid4()),
        "observed_at": observed.isoformat(),
        "source_id": source,
        "original_path": path,
        "sha256": sha,
        "size_bytes": 7,
        **extra,
    }


def _snapshot(db_path: str) -> list[Any]:
    conn = sqlite3.connect(db_path)
    try:
        return [
            conn.execute(f"SELECT * FROM {t} ORDER BY 1").fetchall()
            for t in ("file_version", "artifact", "meta")
        ]
    finally:
        conn.close()


def _seed(db_path: str, fn) -> Any:
    conn = sqlite3.connect(db_path, isolation_level=None)
    try:
        return fn(conn)
    finally:
        conn.close()


def _assert_refused(api: Api, db_path: str, item: dict[str, Any]) -> None:
    before = _snapshot(db_path)
    resp = api.post("/batch", {"items": [item]})
    assert resp.status == 403, resp.raw
    assert resp.problem_type == "forbidden"
    assert resp.json["sources"] == ["fonte-b"]
    assert "fonte-b" in resp.json["detail"]
    assert _snapshot(db_path) == before


def test_refusal_tells_what_to_do(api: Api, db_path: str) -> None:
    _seed(
        db_path,
        lambda c: factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=A,
            source_id="fonte-b",
            verified=True,
            gdrive_path=PATH_B,
        ),
    )
    resp = api.post("/batch", {"items": [_item(PATH_B, A)]})
    assert resp.status == 403
    assert resp.problem_type == "forbidden"
    assert resp.json["sources"] == ["fonte-b"]
    assert "mesma chave" in resp.json["detail"]
    assert "mesmo caminho com o mesmo conteúdo" in resp.json["detail"]


def test_key_of_a_cannot_heal_a_version_of_b(api: Api, db_path: str) -> None:
    _seed(
        db_path,
        lambda c: factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=A,
            source_id="fonte-b",
            verified=True,
            gdrive_path=PATH_B,
        ),
    )
    _assert_refused(api, db_path, _item(PATH_B, A, etag='"x"', content_type="t"))


def test_key_of_a_cannot_reobserve_a_version_of_b(api: Api, db_path: str) -> None:
    def seed(c: sqlite3.Connection) -> None:
        factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=A,
            source_id="fonte-b",
            verified=True,
            gdrive_path=PATH_B,
            observed_at="2026-04-01T00:00:00.000000Z",
        )
        factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=B,
            source_id="fonte-b",
            verified=True,
            gdrive_path=versioned_path(PATH_B, B),
            observed_at="2026-04-02T00:00:00.000000Z",
        )

    _seed(db_path, seed)
    _assert_refused(api, db_path, _item(PATH_B, A, observed=LATE))


def test_key_of_a_cannot_repair_an_object_of_b(api: Api, db_path: str) -> None:
    first, _ = _seed(
        db_path, lambda c: seed_overwritten_object(c, original_path=PATH_B)
    )
    dest = versioned_path(PATH_B, first)
    _assert_refused(api, db_path, _item(PATH_B, first, verified=True, gdrive_path=dest))


def test_key_of_a_cannot_reuse_an_event_id_of_b(api: Api, db_path: str) -> None:
    event = str(uuid.uuid4())
    _seed(
        db_path,
        lambda c: factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=A,
            source_id="fonte-b",
            verified=True,
            gdrive_path=PATH_B,
            event_id=event,
        ),
    )
    item = _item("fonte-a/outro.csv", B)
    item["event_id"] = event
    _assert_refused(api, db_path, item)


def test_new_content_on_a_path_shared_with_b_is_accepted(
    api: Api, db_path: str
) -> None:
    """Dividir só o caminho não basta para recusar: inserir conteúdo novo não toca a
    versão da outra fonte."""
    _seed(
        db_path,
        lambda c: factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=A,
            source_id="fonte-b",
            verified=True,
            gdrive_path=PATH_B,
        ),
    )
    resp = api.post("/batch", {"items": [_item(PATH_B, B)]})
    assert resp.status == 200, resp.raw
    [r] = resp.json["results"]
    assert (r["outcome"], r["verified"], r["replayed"]) == ("inserted", False, False)
    rows = (
        sqlite3.connect(db_path)
        .execute(
            "SELECT source_id FROM file_version WHERE original_path = ? ORDER BY id",
            (PATH_B,),
        )
        .fetchall()
    )
    assert rows == [("fonte-b",), ("fonte-a",)]


def test_reobservation_ignores_a_newer_version_of_another_source(
    server: LedgerServer, db_path: str, clock: ManualClock
) -> None:
    """A versão mais nova do caminho é de outra fonte: a da chave não volta."""
    both = HostKeys(db_path, clock=clock).create(
        "ambas", collect=("fonte-a", "fonte-b")
    )
    api = Api(server, both)

    def seed(c: sqlite3.Connection) -> None:
        factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=A,
            source_id="fonte-a",
            verified=True,
            gdrive_path=PATH_B,
            observed_at="2026-04-01T00:00:00.000000Z",
        )
        factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=B,
            source_id="fonte-b",
            verified=True,
            gdrive_path=versioned_path(PATH_B, B),
            observed_at="2026-04-02T00:00:00.000000Z",
        )

    _seed(db_path, seed)
    resp = api.post(
        "/batch", {"items": [_item(PATH_B, A, source="fonte-a", observed=LATE)]}
    )
    assert resp.status == 200, resp.raw
    [r] = resp.json["results"]
    assert (r["outcome"], r["reobserved"]) == ("duplicate", False)


def test_key_with_a_and_b_still_heals_and_reobserves(
    server: LedgerServer, db_path: str, clock: ManualClock
) -> None:
    both = HostKeys(db_path, clock=clock).create(
        "ambas", collect=("fonte-a", "fonte-b")
    )
    api = Api(server, both)

    def seed(c: sqlite3.Connection) -> None:
        factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=A,
            source_id="fonte-b",
            verified=True,
            gdrive_path=PATH_B,
            observed_at="2026-04-01T00:00:00.000000Z",
        )
        factories.seed_version(
            c,
            original_path=PATH_B,
            sha256=B,
            source_id="fonte-b",
            verified=True,
            gdrive_path=versioned_path(PATH_B, B),
            observed_at="2026-04-02T00:00:00.000000Z",
        )

    _seed(db_path, seed)
    resp = api.post(
        "/batch",
        {"items": [_item(PATH_B, A, source="fonte-b", observed=LATE, etag='"e"')]},
    )
    assert resp.status == 200, resp.raw
    [r] = resp.json["results"]
    assert (r["healed"], r["reobserved"]) == (True, True)


def test_registrar_filter_is_a_second_barrier(db_path: str) -> None:
    """Mesmo sem a conferência da rota, ``fontes`` impede cura, reobservação e
    reparo de versão de outra fonte."""
    first, _ = _seed(
        db_path, lambda c: seed_overwritten_object(c, original_path=PATH_B)
    )
    before = _snapshot(db_path)
    conn = db.connect(db_path)
    try:
        dest = versioned_path(PATH_B, first)
        items = [
            BatchItem.model_validate(
                _item(
                    PATH_B,
                    first,
                    verified=True,
                    gdrive_path=dest,
                    observed=EARLY + timedelta(days=9),
                    etag='"e"',
                )
            )
        ]
        with db.write(conn):
            batch.registrar(
                conn, items, agora=EARLY, key_id=None, fontes=frozenset({"fonte-a"})
            )
    finally:
        conn.close()
    after = _snapshot(db_path)
    # só o artefato é renovado (last_seen_at); nenhuma versão muda
    assert after[0] == before[0]
    assert after[2] == before[2]
