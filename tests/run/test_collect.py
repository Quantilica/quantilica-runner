"""Etapas de coleta e de registro: plano, degradações, prazo e registro concorrente."""

from __future__ import annotations

import dataclasses
import json
import os
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest
from support.fake_collection import _STREAM_CODE, FakeCollection, FakeHandle
from support.round_world import GENERATION_ID, World, make_world

from quantilica.runner.collection import (
    FromPlan,
    Full,
    RegisterResult,
    StepResult,
    SyncMode,
    SyncResult,
)
from quantilica.runner.config import ReplicaConfig
from quantilica.runner.run import RunOptions, state
from quantilica.runner.run.context import RoundContext, StageResult
from quantilica.runner.run.stages_collect import (
    plan_blocker,
    stage_coleta,
    stage_registro,
)

REAL = {"coleta": stage_coleta, "registro": stage_registro}
ALL_CAPABILITIES = {
    "check_out": True,
    "sync_from_plan": True,
    "sync_force": True,
    "summary_json": True,
}
OLD_UID = "11111111-2222-3333-4444-555555555555"


class RecordingCollection(FakeCollection):
    """A coleta de mentira que também guarda o modo de cada ``sync``."""

    def __init__(self, **kw: Any) -> None:
        super().__init__(**kw)
        self.modes: list[SyncMode] = []

    def sync(self, ctx: Any, mode: SyncMode) -> SyncResult:
        self.modes.append(mode)
        return super().sync(ctx, mode)


def world(
    tmp_path: Path,
    fake: FakeCollection,
    *,
    capabilities: dict[str, bool] | None = None,
    stages: dict[str, Callable[[RoundContext], StageResult]] | None = None,
    **kw: Any,
) -> World:
    w = make_world(tmp_path, collection=fake, stages=REAL | (stages or {}), **kw)
    if capabilities is not None:
        path = w.folders.geracoes / GENERATION_ID / "geracao.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        data["capacidades"] = capabilities
        path.write_text(json.dumps(data), encoding="utf-8")
    return w


def planning(tmp_path: Path, fake: FakeCollection | None = None, **kw: Any) -> World:
    return world(
        tmp_path, fake or RecordingCollection(), capabilities=ALL_CAPABILITIES, **kw
    )


# --- plano e degradações ---------------------------------------------------------


def test_plan_mode_runs_check_plan_sync_and_register(tmp_path: Path) -> None:
    fake = RecordingCollection()
    w = planning(tmp_path, fake)
    assert w.run() == 0
    assert fake.calls == ["check", "plan", "sync", "register"]
    (mode,) = fake.modes
    assert isinstance(mode, FromPlan)
    assert mode.force is True
    assert mode.plan.name == "plano.json"
    summary = w.last_summary()
    assert summary["modo_de_plano"] == "plano"
    assert summary["degradacoes"] == []
    assert summary["coleta"]["total"] == 1
    assert summary["coleta"]["ok"] == 1
    assert summary["registro"]["registrados"] == 1
    # os arquivos de plano não ficam depois da rodada
    assert not (w.folders.rounds("rtn") / "plano").exists()


def test_keep_plan_leaves_the_plan_files(tmp_path: Path) -> None:
    w = planning(tmp_path)
    assert w.run(RunOptions(manter_plano=True)) == 0
    folder = w.folders.rounds("rtn") / "plano"
    assert sorted(p.name for p in folder.iterdir()) == ["bruto.json", "plano.json"]


def test_no_capability_or_plan_off_goes_straight_to_a_full_sync(
    tmp_path: Path,
) -> None:
    fake = RecordingCollection()
    w = world(tmp_path / "a", fake)  # a geração não declara capacidades
    assert w.run() == 0
    assert fake.calls == ["sync", "register"]
    assert fake.modes == [Full()]
    assert w.last_summary()["modo_de_plano"] == "completo"

    off = RecordingCollection()
    w = planning(tmp_path / "b", off)
    assert w.run(RunOptions(plano="desligado")) == 0
    assert off.calls == ["sync", "register"]

    config_off = RecordingCollection()
    w = planning(tmp_path / "c", config_off, fonte={"plano": "desligado"})
    assert w.run() == 0
    assert config_off.calls == ["sync", "register"]
    # a opção da linha de comando vence a configuração
    forced = RecordingCollection()
    w = planning(tmp_path / "d", forced, fonte={"plano": "desligado"})
    assert w.run(RunOptions(plano="auto")) == 0
    assert forced.calls == ["check", "plan", "sync", "register"]


def test_plan_blocker_covers_excluded_sources_and_missing_capabilities() -> None:
    from types import SimpleNamespace

    def fake_ctx(**over: Any) -> Any:
        base: dict[str, Any] = {
            "opts": RunOptions(),
            "source_config": SimpleNamespace(plano="auto"),
            "source": SimpleNamespace(plano_excluido=False),
            "capabilities": SimpleNamespace(**ALL_CAPABILITIES),
        }
        base.update(over)
        return SimpleNamespace(**base)

    assert plan_blocker(fake_ctx()) is None
    excluded = plan_blocker(fake_ctx(source=SimpleNamespace(plano_excluido=True)))
    assert excluded is not None and "fora do modo de plano" in excluded
    caps = dict(ALL_CAPABILITIES, sync_force=False)
    missing = plan_blocker(fake_ctx(capabilities=SimpleNamespace(**caps)))
    assert missing is not None and "sync_force" in missing


def test_check_failure_is_retried_once_after_20_seconds_then_degrades(
    tmp_path: Path,
) -> None:
    sleeps: list[float] = []
    messages: list[str] = []
    fake = RecordingCollection(script={"check": [StepResult(7)]})
    w = planning(tmp_path, fake, sleep=sleeps.append, echo=messages.append)
    assert w.run() == 0
    assert fake.calls == ["check", "check", "sync", "register"]
    assert fake.modes == [Full()]
    assert sum(sleeps) == 20
    line = "Modo de plano degradado: check exit=7 -> sync completo"
    assert w.last_summary()["degradacoes"] == [line]
    assert f"[Aviso] {line}" in messages
    assert w.last_summary()["modo_de_plano"] == "completo"


def test_check_that_recovers_on_the_retry_keeps_the_plan(tmp_path: Path) -> None:
    fake = RecordingCollection(script={"check": [StepResult(7), StepResult(0)]})
    w = planning(tmp_path, fake, sleep=lambda _s: None)
    assert w.run() == 0
    assert fake.calls == ["check", "check", "plan", "sync", "register"]
    assert w.last_summary()["degradacoes"] == []


def test_empty_check_output_degrades(tmp_path: Path) -> None:
    class Empty(RecordingCollection):
        def check(self, ctx: Any, *, out: Path) -> StepResult:
            self._record("check")
            out.write_text("", encoding="utf-8")
            return StepResult(0)

    fake = Empty()
    w = planning(tmp_path, fake, sleep=lambda _s: None)
    assert w.run() == 0
    assert fake.calls == ["check", "check", "sync", "register"]
    assert fake.modes == [Full()]


def test_check_timeout_does_not_degrade_and_the_registration_still_drains(
    tmp_path: Path,
) -> None:
    fake = RecordingCollection(script={"check": [StepResult(124)]})
    w = planning(tmp_path, fake)
    assert w.run() == 124
    assert fake.calls == ["check", "register"]  # nada de sync completo
    assert w.last_summary()["resultado"] == "timeout"


def test_plan_failures_degrade_by_exit_code(tmp_path: Path) -> None:
    invalid = RecordingCollection(script={"plan": [StepResult(1)]})
    w = planning(tmp_path / "a", invalid)
    assert w.run() == 0
    assert invalid.modes == [Full()]
    assert w.last_summary()["degradacoes"] == [
        "Modo de plano degradado: plan exit=1 -> sync completo"
    ]

    other = RecordingCollection(script={"plan": [StepResult(2)]})
    w = planning(tmp_path / "b", other)
    assert w.run() == 0
    (mode,) = other.modes
    assert isinstance(mode, FromPlan)
    assert mode.force is False
    assert mode.plan.name == "bruto.json"
    assert w.last_summary()["degradacoes"] == [
        "Modo de plano degradado: plan exit=2 -> sync do plano bruto"
    ]
    assert w.last_summary()["modo_de_plano"] == "plano"

    class EmptyPlan(RecordingCollection):
        def plan(self, ctx: Any, *, raw_plan: Path, plan: Path) -> StepResult:
            self._record("plan")
            plan.write_text("", encoding="utf-8")
            return StepResult(0)

    empty = EmptyPlan()
    w = planning(tmp_path / "c", empty)
    assert w.run() == 0
    (mode,) = empty.modes
    assert isinstance(mode, FromPlan) and mode.force is False


def test_degradations_are_recorded_in_the_active_state(tmp_path: Path) -> None:
    seen: dict[str, Any] = {}

    def watching(ctx: RoundContext) -> StageResult:
        seen["dados"] = json.loads(
            ctx.folders.active_round("rtn").read_text(encoding="utf-8")
        )["etapas"]["coleta"]["dados"]
        return StageResult(0)

    fake = RecordingCollection(script={"plan": [StepResult(1)]})
    w = planning(tmp_path, fake, stages={"registro": watching})
    assert w.run() == 0
    assert seen["dados"]["modo"] == "completo"
    assert seen["dados"]["degradacoes"] == [
        "Modo de plano degradado: plan exit=1 -> sync completo"
    ]


# --- sync, prazo e saída ---------------------------------------------------------


def test_partial_sync_does_not_stop_the_round(tmp_path: Path) -> None:
    fake = FakeCollection(
        script={"sync": [SyncResult(3, total=5, succeeded=4, failed=1)]}
    )
    w = world(tmp_path, fake)
    assert w.run() == 3
    assert fake.calls == ["sync", "register"]
    summary = w.last_summary()
    assert summary["resultado"] == "parcial"
    assert summary["coleta"]["falhas"] == 1
    assert summary["etapas"]["registro"]["estado"] == "ok"


def test_failed_sync_still_registers_what_was_downloaded(tmp_path: Path) -> None:
    fake = FakeCollection(
        script={"sync": [SyncResult(1, total=2, succeeded=1, failed=1, errors=("x",))]}
    )
    w = world(tmp_path, fake)
    assert w.run() == 1
    assert fake.calls == ["sync", "register"]
    summary = w.last_summary()
    assert summary["coleta"]["erros"] == ["x"]
    assert summary["etapas"]["coleta"]["estado"] == "falhou"
    assert summary["etapas"]["registro"]["estado"] == "ok"


def test_failed_sync_does_not_let_the_conversion_run(tmp_path: Path) -> None:
    converted: list[bool] = []

    def conversao(ctx: RoundContext) -> StageResult:
        converted.append(True)
        return StageResult(0)

    fake = FakeCollection(script={"sync": [SyncResult(1, total=1, failed=1)]})
    w = world(
        tmp_path, fake, roles=("coletar", "converter"), stages={"conversao": conversao}
    )
    assert w.run() == 1
    assert fake.calls == ["sync", "register"]
    assert converted == []
    assert w.last_summary()["etapas"]["registro"]["estado"] == "ok"


def test_partial_sync_still_lets_the_conversion_run(tmp_path: Path) -> None:
    converted: list[bool] = []

    def conversao(ctx: RoundContext) -> StageResult:
        converted.append(True)
        return StageResult(0)

    fake = FakeCollection(script={"sync": [SyncResult(3, total=2, failed=1)]})
    w = world(
        tmp_path, fake, roles=("coletar", "converter"), stages={"conversao": conversao}
    )
    assert w.run() == 3
    assert converted == [True]


def test_register_failure_is_the_round_failure(tmp_path: Path) -> None:
    fake = FakeCollection(script={"register": [RegisterResult(1)]})
    w = world(tmp_path, fake)
    assert w.run() == 1


def test_one_deadline_covers_the_steps_and_expiry_skips_the_next(
    tmp_path: Path,
) -> None:
    now = [0.0]

    def slow_check(ctx: RoundContext) -> StepResult:
        now[0] += 150  # passa do prazo de 100 s
        return StepResult(0)

    fake = RecordingCollection(script={"check": [slow_check]})
    w = planning(tmp_path, fake, fonte={"timeout": 100}, monotonic=lambda: now[0])
    assert w.run() == 124
    assert fake.calls == ["check", "register"]  # nem plan nem sync iniciam
    assert w.last_summary()["resultado"] == "timeout"


def test_the_deadline_starts_after_the_queue(tmp_path: Path) -> None:
    now = [0.0]
    seen: dict[str, float | None] = {}

    def sync(ctx: RoundContext) -> SyncResult:
        seen["restante"] = ctx.deadline.restante()
        return SyncResult(0)

    fake = FakeCollection(script={"sync": [sync]})
    w = world(tmp_path, fake, fonte={"timeout": 100}, monotonic=lambda: now[0])
    assert w.run() == 0
    assert seen["restante"] == 100


# --- registro concorrente --------------------------------------------------------


def streaming(
    tmp_path: Path, script: dict[str, Sequence[Any]] | None = None, **kw: Any
) -> tuple[World, FakeCollection]:
    fake = FakeCollection(
        streams_during_sync=True, script=script, journal=tmp_path / "chamadas.txt"
    )
    return world(tmp_path, fake, **kw), fake


def journal_of(tmp_path: Path) -> list[str]:
    return (tmp_path / "chamadas.txt").read_text(encoding="utf-8").split()


def test_concurrent_registration_order_and_the_pgid_in_the_lock(
    tmp_path: Path,
) -> None:
    seen: dict[str, Any] = {}

    def at_sync(ctx: RoundContext) -> SyncResult:
        assert ctx.lock is not None
        seen["during"] = ctx.lock.meta.stream_pgid
        return SyncResult(0, total=1, succeeded=1)

    def at_register(ctx: RoundContext) -> StageResult:
        assert ctx.lock is not None
        seen["after"] = ctx.lock.meta.stream_pgid
        return stage_registro(ctx)

    w, _ = streaming(
        tmp_path,
        {"sync": [at_sync]},
        capabilities=ALL_CAPABILITIES,
        stages={"registro": at_register},
    )
    assert w.run() == 0
    assert journal_of(tmp_path) == [
        "start_registration", "check", "plan", "sync", "finish_registration",
    ]  # fmt: skip
    assert seen["during"] == 4242
    assert seen["after"] == 4242  # o registro roda; o pgid sai ao fim do dreno
    assert w.last_summary()["registro"]["registrados"] == 1


def test_pgid_leaves_the_lock_after_a_good_drain(tmp_path: Path) -> None:
    seen: dict[str, Any] = {}

    def after(ctx: RoundContext) -> StageResult:
        result = stage_registro(ctx)
        assert ctx.lock is not None
        seen["pgid"] = ctx.lock.meta.stream_pgid
        return result

    w, _ = streaming(tmp_path, stages={"registro": after})
    assert w.run() == 0
    assert seen["pgid"] is None


def test_failed_sync_still_drains_the_registration(tmp_path: Path) -> None:
    w, _ = streaming(tmp_path, {"sync": [SyncResult(1, total=1, failed=1)]})
    assert w.run() == 1
    assert journal_of(tmp_path) == ["start_registration", "sync", "finish_registration"]


@pytest.mark.parametrize("where", ["check", "plan", "sync"])
def test_exception_in_a_step_drains_and_the_error_is_the_rounds(
    tmp_path: Path, where: str
) -> None:
    def boom(ctx: RoundContext) -> Any:
        raise RuntimeError("falha do passo")

    w, _ = streaming(tmp_path, {where: [boom]}, capabilities=ALL_CAPABILITIES)
    assert w.run() == 1
    calls = journal_of(tmp_path)
    assert calls[0] == "start_registration"
    assert calls[-1] == "finish_registration"
    assert "register" not in calls
    assert w.last_summary()["etapas"]["coleta"]["estado"] == "falhou"
    assert w.last_summary()["registro"] is not None  # o dreno gravou o bloco


def test_drain_that_fails_keeps_the_pgid_and_the_step_error_wins(
    tmp_path: Path,
) -> None:
    seen: dict[str, Any] = {}

    def boom(ctx: RoundContext) -> Any:
        raise RuntimeError("falha do passo")

    def broken_drain(ctx: Any) -> Any:
        raise OSError("dreno quebrou")

    def watching(ctx: RoundContext) -> StageResult:
        try:
            return stage_coleta(ctx)
        except BaseException as error:
            assert ctx.lock is not None
            seen["pgid"] = ctx.lock.meta.stream_pgid
            seen["error"] = str(error)
            raise

    w, _ = streaming(
        tmp_path,
        {"sync": [boom], "finish_registration": [broken_drain]},
        stages={"coleta": watching},
    )
    assert w.run() == 1
    assert seen == {"pgid": 4242, "error": "falha do passo"}


def test_a_signal_during_the_collection_drains_there_and_skips_the_registry(
    tmp_path: Path,
) -> None:
    def signalled(ctx: RoundContext) -> SyncResult:
        ctx.signal_number = 15
        ctx.interrupted.set()
        return SyncResult(143)

    w, _ = streaming(tmp_path, {"sync": [signalled]})
    assert w.run() == 143
    assert journal_of(tmp_path) == ["start_registration", "sync", "finish_registration"]
    assert w.active() is not None  # a próxima rodada retoma


def test_disk_abort_drains_the_registration_in_the_collection(tmp_path: Path) -> None:
    def aborted(ctx: RoundContext) -> SyncResult:
        assert ctx.watchdog is not None
        ctx.watchdog.aborted_by_disk = True
        ctx.abort.set()
        return SyncResult(143)

    w, _ = streaming(tmp_path, {"sync": [aborted]}, limites={"apaga_local": True})
    assert w.run() == 75
    assert journal_of(tmp_path) == ["start_registration", "sync", "finish_registration"]


def test_a_real_concurrent_registration_process_is_started_and_drained(
    tmp_path: Path,
) -> None:
    seen: dict[str, Any] = {}
    stop = tmp_path / "parar"

    def start(ctx: RoundContext) -> FakeHandle:
        step = ctx.start_step(
            [sys.executable, "-c", _STREAM_CODE],
            name="ingest-stream",
            env_extra={"FAKE_STREAM_STOP": str(stop)},
        )
        seen["pid"] = step.pid
        return FakeHandle(step.pgid, step, stop)

    def at_sync(ctx: RoundContext) -> SyncResult:
        assert ctx.lock is not None
        seen["pgid_na_trava"] = ctx.lock.meta.stream_pgid
        seen["vivo_no_sync"] = _alive(seen["pid"])
        return SyncResult(0, total=1, succeeded=1)

    w, _ = streaming(tmp_path, {"start_registration": [start], "sync": [at_sync]})
    try:
        assert w.run() == 0
    finally:
        if _alive(seen.get("pid")):  # só o processo que este teste criou
            os.kill(seen["pid"], 9)
    assert seen["pgid_na_trava"] == seen["pid"]
    assert seen["vivo_no_sync"] is True
    assert stop.exists()
    assert not _alive(seen["pid"])


def _alive(pid: int | None) -> bool:
    if pid is None:
        return False
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as handle:
            return handle.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


# --- retomada --------------------------------------------------------------------


def plant(w: World, etapas: dict[str, Any]) -> None:
    data = {
        "versao": 1,
        "run_uid": OLD_UID,
        "fonte": "rtn",
        "geracao": GENERATION_ID,
        "config_hash": state.config_hash(w.cfg, "rtn"),
        "papeis": ["coletar"],
        "tentativa": 1,
        "retomada_de": None,
        "iniciada_em": state.utc_text(time.time() - 3600),
        "pid": 999_999,
        "starttime": 1,
        "estado": "executando",
        "etapas": etapas,
    }
    path = w.folders.active_round("rtn")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def test_resume_after_the_collection_restarts_and_drains_the_registration(
    tmp_path: Path,
) -> None:
    w, _ = streaming(tmp_path)
    plant(
        w, {"coleta": {"estado": "ok", "exit": 0}, "registro": {"estado": "executando"}}
    )
    assert w.run() == 0
    assert journal_of(tmp_path) == ["start_registration", "finish_registration"]
    assert w.last_summary()["retomada"] is True


def test_resume_without_streaming_only_registers(tmp_path: Path) -> None:
    fake = FakeCollection()
    w = world(tmp_path, fake)
    plant(
        w, {"coleta": {"estado": "ok", "exit": 0}, "registro": {"estado": "executando"}}
    )
    assert w.run() == 0
    assert fake.calls == ["register"]


def test_a_redone_collection_discards_the_previous_registration(
    tmp_path: Path,
) -> None:
    fake = FakeCollection()
    w = world(tmp_path, fake)
    plant(
        w,
        {
            "coleta": {"estado": "falhou", "exit": 1},
            "registro": {"estado": "ok", "exit": 0},
        },
    )
    assert w.run() == 0
    assert fake.calls == ["sync", "register"]


def test_a_round_interrupted_in_the_registry_is_resumed_with_a_new_drain(
    tmp_path: Path,
) -> None:
    attempts: list[int] = []

    def interrupted(ctx: RoundContext) -> StageResult:
        attempts.append(ctx.attempt)
        if len(attempts) == 1:
            raise KeyboardInterrupt
        return stage_registro(ctx)

    w, _ = streaming(tmp_path, stages={"registro": interrupted})
    assert w.run() == 130
    assert w.active() is not None
    assert w.run() == 0
    assert attempts == [1, 2]
    # a primeira rodada deixou o registro iniciado; a segunda o inicia de novo e o drena
    assert journal_of(tmp_path) == [
        "start_registration", "sync", "start_registration", "finish_registration",
    ]  # fmt: skip


# --- réplica ---------------------------------------------------------------------


def with_replica(w: World) -> World:
    w.cfg = dataclasses.replace(w.cfg, replica=ReplicaConfig(destino="r:caminho"))
    return w


def test_replica_is_sent_after_a_good_registration(tmp_path: Path) -> None:
    fake = FakeCollection()
    w = with_replica(world(tmp_path / "a", fake))
    assert w.run() == 0
    assert fake.calls == ["sync", "register", "send_replica"]

    without = FakeCollection()
    assert world(tmp_path / "b", without).run() == 0
    assert "send_replica" not in without.calls


def test_replica_is_not_sent_when_the_registration_failed_and_its_failure_counts(
    tmp_path: Path,
) -> None:
    failed = FakeCollection(script={"register": [RegisterResult(1)]})
    w = with_replica(world(tmp_path / "a", failed))
    assert w.run() == 1
    assert "send_replica" not in failed.calls

    bad = FakeCollection(script={"send_replica": [StepResult(1)]})
    w = with_replica(world(tmp_path / "b", bad))
    assert w.run() == 1
