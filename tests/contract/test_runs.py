"""Execuções: abrir (idempotente por ``run_uid``), fechar e ler."""

from __future__ import annotations

from quantilica.core.ledger_contract import RunGetResponse, RunResponse

from .api import Api
from .data import item, uid

STARTED = "2026-01-01T10:00:00Z"
FINISHED = "2026-01-01T10:05:30Z"


def _open(api: Api, run_uid: str, **extra: object):
    body = {
        "run_uid": run_uid,
        "fetcher": "contrato",
        "command": "stream",
        "slug": "t",
        "started_at": STARTED,
        **extra,
    }
    return api.post("/runs", body)


def test_open_is_created_once_and_idempotent(api: Api) -> None:
    run_uid = uid()
    first = _open(api, run_uid, details={"x": 1})
    assert first.status == 201
    RunResponse.model_validate(first.json)
    assert first.json["created"] is True
    data = first.json["data"]
    assert (data["run_uid"], data["status"], data["details"]) == (
        run_uid,
        "running",
        {"x": 1},
    )
    assert data["finished_at"] is None and data["started_at"] == STARTED
    again = api.post(
        "/runs", {"run_uid": run_uid, "fetcher": "outro", "command": "outro"}
    )
    assert again.status == 200
    assert again.json["created"] is False
    assert again.json["data"]["fetcher"] == "contrato"


def test_open_and_close_with_the_fields_of_the_contract(api: Api) -> None:
    run_uid = uid()
    _open(api, run_uid, hostname="host", git_sha="abc123", details={"a": 1})
    closed = api.patch(
        f"/runs/{run_uid}",
        {
            "status": "failed",
            "finished_at": FINISHED,
            "exit_code": 2,
            "duration_s": 330,
            "details": {"stats": {"n": 1}},
        },
    )
    assert closed.status == 200
    RunGetResponse.model_validate(closed.json)
    data = closed.json["data"]
    assert (data["status"], data["exit_code"], data["duration_s"]) == ("failed", 2, 330)
    assert data["finished_at"] == FINISHED
    assert data["hostname"] == "host" and data["git_sha"] == "abc123"
    assert data["details"]["stats"] == {"n": 1}


def test_close_success_and_close_unknown_run_is_404(api: Api) -> None:
    run_uid = uid()
    _open(api, run_uid)
    closed = api.patch(
        f"/runs/{run_uid}",
        {"status": "success", "finished_at": FINISHED, "details": {"stats": {"a": 1}}},
    )
    assert closed.status == 200
    assert closed.json["data"]["status"] == "success"
    gone = api.patch(f"/runs/{uid()}", {"status": "success"})
    assert gone.status == 404
    assert gone.problem_type == "not-found"


def test_start_date_with_offset_goes_to_utc_and_keeps_the_fraction(api: Api) -> None:
    resp = _open(api, uid(), started_at="2025-12-31T10:00:00.500000-03:00")
    assert resp.json["data"]["started_at"] == "2025-12-31T13:00:00.500000Z"


def test_get_run_returns_what_was_opened(api: Api) -> None:
    run_uid = uid()
    _open(api, run_uid, details={"k": "v"})
    resp = api.get(f"/runs/{run_uid}")
    assert resp.status == 200
    RunGetResponse.model_validate(resp.json)
    assert resp.json["data"]["run_uid"] == run_uid
    assert resp.json["data"]["details"] == {"k": "v"}


def test_get_unknown_run_is_404(api: Api) -> None:
    resp = api.get(f"/runs/{uid()}")
    assert resp.status == 404
    assert resp.problem_type == "not-found"


def test_a_batch_citing_an_unknown_run_creates_it_and_open_completes_it(
    api: Api, source: str
) -> None:
    run_uid = uid()
    sent = api.post(
        "/batch",
        {"items": [item(source, "a.csv", "a", run_uid=run_uid)]},
    )
    assert sent.status == 200
    provisional = api.get(f"/runs/{run_uid}")
    assert provisional.status == 200
    opened = _open(api, run_uid, fetcher="real", command="real", details={"r": 1})
    assert opened.status == 200
    assert opened.json["created"] is False
    data = opened.json["data"]
    assert (data["fetcher"], data["command"], data["details"]) == (
        "real",
        "real",
        {"r": 1},
    )
    assert data["started_at"] == STARTED  # a menor das duas datas de início
