"""Retomada em processo: as condições que decidem entre retomar e descartar."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import pytest
from support.fake_collection import FakeCollection
from support.round_world import GENERATION_ID, World, make_world

from quantilica.runner.run import RunOptions, state

OLD_UID = "11111111-2222-3333-4444-555555555555"


def world(tmp_path: Path, fake: FakeCollection | None = None, **kw: Any) -> World:
    return make_world(tmp_path, collection=fake or FakeCollection(), **kw)


def plant(w: World, **over: Any) -> None:
    """Deixa um ``ativa.json`` de uma rodada cujo dono morreu depois da coleta."""
    started = over.pop("started", time.time() - 3600)
    data: dict[str, Any] = {
        "versao": 1,
        "run_uid": OLD_UID,
        "fonte": "rtn",
        "geracao": GENERATION_ID,
        "config_hash": state.config_hash(w.cfg, "rtn"),
        "papeis": ["coletar"],
        "tentativa": 1,
        "retomada_de": None,
        "iniciada_em": state.utc_text(started),
        "pid": 999_999,
        "starttime": 1,
        "estado": "executando",
        "etapas": {
            "coleta": {"estado": "ok", "exit": 0, "dados": {"modo": "plano"}},
            "registro": {"estado": "executando"},
        },
    }
    data.update(over)
    path = w.folders.active_round("rtn")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def test_resumes_from_unfinished_stage(tmp_path: Path) -> None:
    fake = FakeCollection()
    w = world(tmp_path, fake)
    plant(w)
    assert w.run() == 0
    assert fake.calls == ["register"]  # a coleta não é refeita
    summary = w.last_summary()
    assert summary["retomada"] is True
    assert summary["run_uid"] == OLD_UID
    assert summary["tentativa"] == 2
    assert summary["etapas"]["coleta"]["estado"] == "ok"
    assert w.active() is None


def test_resume_keeps_the_data_of_finished_stages(tmp_path: Path) -> None:
    seen: dict[str, Any] = {}

    def registro(ctx: Any) -> Any:
        from quantilica.runner.run.context import StageResult

        seen["previous"] = dict(ctx.previous_data("coleta"))
        seen["current"] = dict(ctx.stage_data("coleta"))
        return StageResult(0)

    w = world(tmp_path, stages={"registro": registro})
    plant(w)
    assert w.run() == 0
    assert seen["previous"] == {"modo": "plano"}
    assert seen["current"] == {"modo": "plano"}


@pytest.mark.parametrize(
    ("override", "reason"),
    [
        ({"geracao": "20250101T000000-deadbeef"}, "geração"),
        ({"config_hash": "0" * 64}, "configuração"),
        ({"tentativa": 3}, "tentativas"),
        ({"started": time.time() - 25 * 3600}, "24 horas"),
    ],
)
def test_other_generation_hash_attempts_or_age_discard(
    tmp_path: Path, override: dict[str, Any], reason: str
) -> None:
    fake = FakeCollection()
    w = world(tmp_path, fake)
    plant(w, **override)
    assert w.run() == 0
    assert fake.calls == ["check", "plan", "sync", "register"]
    discarded = {s["run_uid"]: s for s in w.summaries()}[OLD_UID]
    assert discarded["resultado"] == "interrompida"
    (fresh,) = [s for s in w.summaries() if s["run_uid"] != OLD_UID]
    assert fresh["retomada"] is False and fresh["tentativa"] == 1


def test_no_resume_option_discards_the_round(tmp_path: Path) -> None:
    fake = FakeCollection()
    w = world(tmp_path, fake)
    plant(w)
    assert w.run(RunOptions(nao_retomar=True)) == 0
    assert fake.calls == ["check", "plan", "sync", "register"]
    assert {s["run_uid"]: s for s in w.summaries()}[OLD_UID][
        "resultado"
    ] == "interrompida"


def test_an_unreadable_state_is_replaced(tmp_path: Path) -> None:
    fake = FakeCollection()
    w = world(tmp_path, fake)
    path = w.folders.active_round("rtn")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{não é json", encoding="utf-8")
    assert w.run() == 0
    assert fake.calls[0] == "check"


def test_resumed_round_postponed_keeps_the_state_and_counts_the_attempt(
    tmp_path: Path,
) -> None:
    w = world(tmp_path, free_fn=lambda _p: 1_000_000_000)
    plant(w)
    assert w.run() == 75
    kept = w.active()
    assert kept is not None
    assert kept["run_uid"] == OLD_UID and kept["tentativa"] == 2
    assert kept["estado"] == "interrompida"
    # a terceira tentativa é a última; a quarta recomeça
    assert w.run() == 75
    assert w.active()["tentativa"] == 3  # type: ignore[index]
    assert w.run() == 75
    assert w.active() is None or w.active()["run_uid"] != OLD_UID


def test_decide_resume_rules() -> None:
    now = 1_800_000_000.0
    base = {
        "geracao": "g",
        "config_hash": "h",
        "iniciada_em": state.utc_text(now - 60),
        "tentativa": 2,
    }
    ok = state.decide_resume(base, geracao="g", config_hash="h", now=now)
    assert ok.resume
    assert not state.decide_resume(None, geracao="g", config_hash="h", now=now).resume
    assert not state.decide_resume(
        base, geracao="g", config_hash="h", now=now, nao_retomar=True
    ).resume
    assert not state.decide_resume(base, geracao="x", config_hash="h", now=now).resume
    assert not state.decide_resume(
        {**base, "iniciada_em": "ontem"}, geracao="g", config_hash="h", now=now
    ).resume


def test_config_hash_changes_with_what_changes_the_result(tmp_path: Path) -> None:
    a = world(tmp_path / "a")
    b = world(tmp_path / "b", fonte={"timeout": "1h"})
    c = world(tmp_path / "c", fonte={"horario": "*-*-* 03:00:00"})
    assert state.config_hash(a.cfg, "rtn") != state.config_hash(b.cfg, "rtn")
    # o horário não muda o resultado de uma rodada
    assert state.config_hash(a.cfg, "rtn") == state.config_hash(c.cfg, "rtn")


def test_resume_after_a_finished_conversion_closes_the_ledger_run(
    tmp_path: Path,
) -> None:
    w = world(tmp_path, roles=("converter",))
    plant(
        w,
        papeis=["converter"],
        etapas={
            "conversao": {
                "estado": "ok",
                "exit": 0,
                "dados": {"execucao_aberta": True},
            }
        },
    )
    assert w.run() == 0
    assert w.ledger.closed_runs == [(OLD_UID, "success")]


def test_resume_with_collection_done_does_not_take_a_collect_slot(
    tmp_path: Path,
) -> None:
    from quantilica.runner.run.context import StageResult

    held: list[Any] = []

    def conversao(ctx: Any) -> StageResult:
        held.append(ctx.slot)
        return StageResult(0)

    w = world(tmp_path, roles=("coletar", "converter"), stages={"conversao": conversao})
    plant(
        w,
        papeis=["coletar", "converter"],
        etapas={
            "coleta": {"estado": "ok", "exit": 0},
            "registro": {"estado": "ok", "exit": 0},
            "conversao": {"estado": "executando"},
        },
    )
    assert w.run() == 0
    assert held == [None]
