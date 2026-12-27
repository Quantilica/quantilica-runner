"""Acesso ao ledger embutido: leitura paginada, execuções, concessões e escopo da chave."""

from __future__ import annotations

import dataclasses
import threading
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from quantilica.core.ledger_contract import versioned_path
from support.register import register_versions

from quantilica.runner import ledgerapi
from quantilica.runner.config import HostConfig, RunnerConfig, key_scope, parse_config
from quantilica.runner.ledger import open_embedded_client
from quantilica.runner.ledgerapi import (
    EmbeddedLedgerAccess,
    LeaseHeld,
    LedgerError,
    ListingChanged,
)
from quantilica.runner.paths import Folders


@pytest.fixture
def cfg(tmp_path: Path) -> RunnerConfig:
    return parse_config(
        {
            "versao": 1,
            "host": {"id": "a3f9c21b"},
            "dados": {"pasta": str(tmp_path / "dados")},
            "fontes": {
                "fonte-a": {"papel": ["coletar", "converter"]},
                "fonte-b": {"papel": ["coletar"]},
            },
        }
    )


@pytest.fixture
def folders(cfg: RunnerConfig) -> Folders:
    f = Folders.from_config(cfg)
    f.ledger.mkdir(parents=True)
    return f


@pytest.fixture
def access(cfg: RunnerConfig, folders: Folders) -> Iterator[EmbeddedLedgerAccess]:
    with EmbeddedLedgerAccess.open(cfg, folders) as opened:
        yield opened


def _files(n: int, prefix: str = "arq") -> dict[str, bytes]:
    return {
        f"dados/{prefix}{i:02d}.csv": f"conteudo {prefix} {i}".encode()
        for i in range(n)
    }


def _unverified_item(source: str, name: str, content: str) -> dict[str, Any]:
    import hashlib

    return {
        "event_id": str(uuid.uuid4()),
        "observed_at": "2026-05-01T00:00:00Z",
        "source_id": source,
        "dataset_id": "dados",
        "original_path": f"{source}/dados/{name}",
        "sha256": hashlib.sha256(content.encode()).hexdigest(),
        "size_bytes": len(content),
        "url": "https://exemplo.invalid/x",
    }


# --- vigentes ---------------------------------------------------------------------


def test_current_of_an_empty_source(access: EmbeddedLedgerAccess) -> None:
    listing = access.current("fonte-a")
    assert listing.items == ()
    assert listing.signature == access.plan("fonte-a").signature


def test_current_lists_verified_and_pending_versions(
    access: EmbeddedLedgerAccess, tmp_path: Path
) -> None:
    register_versions(access, "fonte-a", tmp_path / "bruto", None, _files(2))
    access.post_batch([_unverified_item("fonte-a", "pendente.csv", "x")])
    listing = access.current("fonte-a")
    assert len(listing.items) == 3
    by_path = {i.path: i for i in listing.items}
    ok = by_path["fonte-a/dados/arq00.csv"]
    assert ok.verified and ok.gdrive_issue is None
    assert ok.gdrive_path == versioned_path(ok.path, ok.sha256)
    assert ok.size_bytes == len(b"conteudo arq 0")
    pending = by_path["fonte-a/dados/pendente.csv"]
    assert not pending.verified
    assert pending.gdrive_issue == "not-verified" and pending.gdrive_path is None
    assert [i.path for i in listing.items] == sorted(by_path)


def test_current_follows_the_pages(
    access: EmbeddedLedgerAccess, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    register_versions(access, "fonte-a", tmp_path / "bruto", None, _files(7))
    monkeypatch.setattr(ledgerapi, "PAGE_SIZE", 3)
    listing = access.current("fonte-a")
    assert [i.path for i in listing.items] == [
        f"fonte-a/dados/arq{i:02d}.csv" for i in range(7)
    ]


def _inject_after_first_page(
    access: EmbeddedLedgerAccess,
    monkeypatch: pytest.MonkeyPatch,
    mutate: Any,
    *,
    times: int,
) -> list[int]:
    """Muda o ledger logo depois da primeira página de cada leitura (até ``times``)."""
    original = access._call
    seen: list[int] = []

    def wrapped(method: str, path: str, **kw: Any) -> Any:
        result = original(method, path, **kw)
        params = kw.get("params") or {}
        if method == "GET" and path.endswith("/current") and not params.get("after"):
            if len(seen) < times:
                seen.append(len(seen))
                mutate(len(seen))
        return result

    monkeypatch.setattr(access, "_call", wrapped)
    return seen


def test_current_restarts_when_the_plan_changes_midway(
    access: EmbeddedLedgerAccess, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    register_versions(access, "fonte-a", tmp_path / "bruto", None, _files(5))
    monkeypatch.setattr(ledgerapi, "PAGE_SIZE", 2)
    seen = _inject_after_first_page(
        access,
        monkeypatch,
        lambda n: register_versions(
            access, "fonte-a", tmp_path / "bruto", None, {f"dados/novo{n}.csv": b"n"}
        ),
        times=1,
    )
    listing = access.current("fonte-a")
    assert seen == [0]
    assert len(listing.items) == 6
    assert listing.signature == access.plan("fonte-a").signature


def test_current_gives_up_after_three_restarts(
    access: EmbeddedLedgerAccess, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    register_versions(access, "fonte-a", tmp_path / "bruto", None, _files(5))
    monkeypatch.setattr(ledgerapi, "PAGE_SIZE", 2)
    seen = _inject_after_first_page(
        access,
        monkeypatch,
        lambda n: register_versions(
            access, "fonte-a", tmp_path / "bruto", None, {f"dados/n{n}.csv": b"n"}
        ),
        times=99,
    )
    with pytest.raises(ListingChanged) as info:
        access.current("fonte-a")
    assert info.value.status == 412
    assert len(seen) == ledgerapi.MAX_LISTING_RESTARTS + 1


def test_current_of_a_source_outside_the_scope_is_not_hidden(
    access: EmbeddedLedgerAccess,
) -> None:
    # fonte desconhecida: o ledger responde com a lista vazia, não com erro
    assert access.current("fonte-z").items == ()


def test_plan_counts(access: EmbeddedLedgerAccess, tmp_path: Path) -> None:
    before = access.plan("fonte-a")
    assert (before.count, before.size_bytes) == (0, 0)
    register_versions(access, "fonte-a", tmp_path / "bruto", None, _files(3))
    after = access.plan("fonte-a")
    assert after.count == 3 and after.size_bytes > 0
    assert after.signature != before.signature
    assert after.source_id == "fonte-a"


def test_exceptions_list_active_paths(access: EmbeddedLedgerAccess) -> None:
    assert access.exceptions() == ()
    for path, source in (("fonte-a/x.csv", "fonte-a"), ("fonte-b/y.csv", "fonte-b")):
        access._call(
            "POST",
            "/exceptions",
            body={"path": path, "motivo": "teste", "source_id": source},
        )
    assert access.exceptions("fonte-a") == ("fonte-a/x.csv",)
    assert access.exceptions() == ("fonte-a/x.csv", "fonte-b/y.csv")


# --- execuções ----------------------------------------------------------------------


def test_open_and_close_run(access: EmbeddedLedgerAccess) -> None:
    uid = uuid.uuid4()
    opened = access.open_run(uid, fetcher="runner", command="run", slug="fonte-a")
    assert opened.created and opened.status == "running" and opened.run_uid == str(uid)
    again = access.open_run(str(uid), fetcher="runner", command="run", slug="fonte-a")
    assert not again.created
    access.close_run(uid, status="success", exit_code=0, duration_s=5)
    _, data = access._call("GET", f"/runs/{uid}")
    assert data["data"]["status"] == "success"
    assert data["data"]["exit_code"] == 0 and data["data"]["duration_s"] == 5
    access.close_run(uid, status="success", exit_code=0)  # repetir é seguro


def test_close_unknown_run_is_404(access: EmbeddedLedgerAccess) -> None:
    with pytest.raises(LedgerError) as info:
        access.close_run(uuid.uuid4(), status="failed")
    assert info.value.status == 404


# --- concessões ---------------------------------------------------------------------


def test_lease_lifecycle_uses_the_host_id_as_holder(
    access: EmbeddedLedgerAccess, cfg: RunnerConfig
) -> None:
    assert access.holder == cfg.host.id == "a3f9c21b"
    name = "ingest:stream:fonte-a"
    lease = access.acquire_lease(name, ttl_seconds=60, details={"pid": 1})
    assert (lease.name, lease.holder, lease.details) == (name, "a3f9c21b", {"pid": 1})
    renewed = access.renew_lease(name, ttl_seconds=120)
    assert renewed.expires_at > lease.expires_at
    assert access.release_lease(name) is True
    assert access.release_lease(name) is False


def test_lease_held_by_another_holder_raises_with_the_lease(
    access: EmbeddedLedgerAccess, cfg: RunnerConfig, folders: Folders
) -> None:
    name = "ingest:stream:fonte-a"
    access.acquire_lease(name, ttl_seconds=60)
    other_cfg = dataclasses.replace(cfg, host=HostConfig(id="b4e8d32c"))
    with EmbeddedLedgerAccess.open(other_cfg, folders) as other:
        with pytest.raises(LeaseHeld) as info:
            other.acquire_lease(name, ttl_seconds=60)
        assert info.value.status == 409
        assert info.value.lease is not None
        assert info.value.lease["holder"] == "a3f9c21b"
        with pytest.raises(LeaseHeld):
            other.renew_lease(name)
        with pytest.raises(LeaseHeld):
            other.release_lease(name)


def test_lease_for_a_source_outside_the_scope_is_403(
    access: EmbeddedLedgerAccess,
) -> None:
    with pytest.raises(LedgerError) as info:
        access.acquire_lease("ingest:stream:fonte-fora", ttl_seconds=30)
    assert info.value.status == 403


def test_convert_lease_follows_the_convert_role(access: EmbeddedLedgerAccess) -> None:
    assert access.acquire_lease("lake:build:fonte-a", ttl_seconds=30).holder
    with pytest.raises(LedgerError) as info:
        access.acquire_lease("lake:build:fonte-b", ttl_seconds=30)
    assert info.value.status == 403


# --- lote ------------------------------------------------------------------------------


def test_plan_batch_then_post_batch(
    access: EmbeddedLedgerAccess, tmp_path: Path
) -> None:
    content = b"abc"
    outcome = register_versions(
        access, "fonte-a", tmp_path / "bruto", None, {"dados/a.csv": content}
    )
    assert outcome.counts["inserted"] == 1
    result = outcome.results[0]
    assert result["verified"] is True
    import hashlib

    digest = hashlib.sha256(content).hexdigest()
    plan = access.plan_batch([("fonte-a/dados/a.csv", digest)])
    assert plan[0].action == "skip"
    fresh = access.plan_batch([("fonte-a/dados/novo.csv", digest)])
    assert fresh[0].action in {"alias", "upload"}


def test_error_carries_problem_and_status(access: EmbeddedLedgerAccess) -> None:
    with pytest.raises(LedgerError) as info:
        access.post_batch([{"original_path": "x"}])
    assert info.value.status == 422
    assert info.value.type == "validation-error"
    assert "POST /batch" in str(info.value)


# --- escopo da chave ------------------------------------------------------------------


def test_two_sources_share_the_host_key(
    cfg: RunnerConfig, folders: Folders, tmp_path: Path
) -> None:
    """Duas fontes no mesmo host abrem o ledger, registram e pegam a concessão."""
    assert key_scope(cfg) == (("fonte-a", "fonte-b"), ("fonte-a",))
    bruto = tmp_path / "bruto"
    errors: list[BaseException] = []
    first = EmbeddedLedgerAccess.open(cfg, folders)
    second = EmbeddedLedgerAccess.open(cfg, folders)  # reabre com o mesmo escopo
    barrier = threading.Barrier(2)

    def work(access: EmbeddedLedgerAccess, source: str) -> None:
        try:
            barrier.wait(timeout=30)
            lease = access.acquire_lease(f"ingest:stream:{source}", ttl_seconds=60)
            assert lease.holder == "a3f9c21b"
            outcome = register_versions(access, source, bruto, None, _files(4, source))
            assert outcome.counts["inserted"] == 4
            assert access.release_lease(f"ingest:stream:{source}") is True
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    threads = [
        threading.Thread(target=work, args=(first, "fonte-a")),
        threading.Thread(target=work, args=(second, "fonte-b")),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    first.close()
    second.close()
    assert errors == []
    with EmbeddedLedgerAccess.open(cfg, folders) as check:
        assert len(check.current("fonte-a").items) == 4
        assert len(check.current("fonte-b").items) == 4


def test_a_narrow_scope_takes_the_other_sources_away(
    cfg: RunnerConfig, folders: Folders
) -> None:
    """O motivo do escopo único: abrir só com uma fonte apaga o acesso às outras."""
    with EmbeddedLedgerAccess.open(cfg, folders) as access:
        access.acquire_lease("ingest:stream:fonte-a", ttl_seconds=30)
        open_embedded_client(
            folders.ledger_db, folders.ledger_key, collect=("fonte-b",), convert=()
        )
        with pytest.raises(LedgerError) as info:
            access.acquire_lease("ingest:stream:fonte-a", ttl_seconds=30)
        assert info.value.status == 403
    # a abertura da rodada devolve o escopo inteiro
    with EmbeddedLedgerAccess.open(cfg, folders) as access:
        access.acquire_lease("ingest:stream:fonte-a", ttl_seconds=30)


def test_the_in_process_http_client_does_not_log_each_request() -> None:
    import logging

    import quantilica.runner.ledgerapi  # noqa: F401

    assert logging.getLogger("httpx2").getEffectiveLevel() >= logging.WARNING
