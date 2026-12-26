"""Contrato da interface de coleta: vale para qualquer implementação de ``Collection``."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from collections.abc import Callable, Iterator
from importlib import metadata
from pathlib import Path

import pytest
from support.fake_collection import (
    FakeCollection,
    FakeContext,
    FakeSource,
    drive_round,
)
from support.run_in_child import TESTS_DIR

from quantilica.runner.collection import (
    UNAVAILABLE_MESSAGE,
    CollectionUnavailable,
    FromPlan,
    Full,
    RegisterResult,
    StepResult,
    SyncResult,
    UnavailableCollection,
    load_collection,
    require_collection,
)
from quantilica.runner.config import parse_config

Factory = Callable[..., FakeCollection]


@pytest.fixture(params=[True, False], ids=["streaming", "sequential"])
def streaming(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


@pytest.fixture
def make(streaming: bool) -> Factory:
    """Fábrica da implementação sob teste (hoje a fake; a de produção entra aqui)."""

    def build(**kwargs: object) -> FakeCollection:
        return FakeCollection(streams_during_sync=streaming, **kwargs)  # type: ignore[arg-type]

    return build


@pytest.fixture
def ctx(tmp_path: Path) -> Iterator[FakeContext]:
    context = FakeContext(FakeSource("fonte-a"), scratch=tmp_path)
    yield context
    context.close()


# --- ordem das chamadas ----------------------------------------------------------


def test_call_order(
    make: Factory, ctx: FakeContext, streaming: bool, tmp_path: Path
) -> None:
    col = make()
    out = drive_round(col, ctx, workdir=tmp_path)
    assert out.exit_code == 0
    if streaming:
        assert col.calls == [
            "start_registration",
            "check",
            "plan",
            "sync",
            "finish_registration",
        ]
    else:
        assert col.calls == ["check", "plan", "sync", "register"]


def test_streaming_pgid_is_set_before_check_and_cleared_at_the_end(
    ctx: FakeContext, tmp_path: Path
) -> None:
    col = FakeCollection(streams_during_sync=True, pgid=777)
    seen: list[int | None] = []
    col.script["check"] = [
        lambda c: (seen.append(c.lock.stream_pgid), StepResult(0))[1]
    ]
    drive_round(col, ctx, workdir=tmp_path)
    assert seen == [777]
    assert ctx.lock.history == [777, None]
    assert ctx.lock.stream_pgid is None


def test_sync_modes_are_accepted(
    make: Factory, ctx: FakeContext, tmp_path: Path
) -> None:
    col = make()
    drive_round(col, ctx, workdir=tmp_path, mode=FromPlan(tmp_path / "p.json", True))
    drive_round(col, ctx, workdir=tmp_path, mode=Full())
    assert col.counts["sync"] == 2


# --- drenagem depois de falha ----------------------------------------------------


def test_registration_drains_what_was_downloaded_after_a_failed_sync(
    ctx: FakeContext, tmp_path: Path
) -> None:
    col = FakeCollection(
        streams_during_sync=True,
        spawn=True,
        script={"sync": [SyncResult(1, total=5, succeeded=2, failed=3)]},
    )
    out = drive_round(col, ctx, workdir=tmp_path)
    assert col.calls[-2:] == ["sync", "finish_registration"]
    assert out.registered.registered == 2
    assert out.exit_code == 1
    assert ctx.lock.stream_pgid is None


def test_partial_sync_exit_3_still_registers(
    make: Factory, ctx: FakeContext, tmp_path: Path
) -> None:
    col = make(script={"sync": [SyncResult(3, total=4, succeeded=3, failed=1)]})
    out = drive_round(col, ctx, workdir=tmp_path)
    assert out.exit_code == 3
    assert out.registered.registered == 3


@pytest.mark.parametrize("stage", ["check", "plan", "sync"])
def test_registration_is_drained_when_the_round_raises(
    ctx: FakeContext, tmp_path: Path, stage: str
) -> None:
    def boom(_: object) -> StepResult:
        raise RuntimeError(f"falha no {stage}")

    col = FakeCollection(streams_during_sync=True, spawn=True, script={stage: [boom]})
    with pytest.raises(RuntimeError, match=f"falha no {stage}"):
        drive_round(col, ctx, workdir=tmp_path)
    assert col.calls[-1] == "finish_registration"
    assert ctx.lock.stream_pgid is None
    assert ctx.lock.history[-1] is None
    (handle,) = ctx.handles
    assert handle.outcome is not None  # o stream real foi drenado, não largado


def test_pgid_stays_on_the_lock_when_the_drain_fails_after_an_error(
    ctx: FakeContext, tmp_path: Path
) -> None:
    def boom(_: object) -> StepResult:
        raise RuntimeError("falha no sync")

    def drain_fails(_: object) -> RegisterResult:
        raise OSError("dreno falhou")

    col = FakeCollection(
        streams_during_sync=True,
        pgid=777,
        script={"sync": [boom], "finish_registration": [drain_fails]},
    )
    with pytest.raises(RuntimeError, match="falha no sync"):
        drive_round(col, ctx, workdir=tmp_path)
    assert col.calls[-1] == "finish_registration"
    assert ctx.lock.stream_pgid == 777  # a recuperação de órfã encerra o grupo


def test_pgid_stays_on_the_lock_when_the_normal_drain_fails(
    ctx: FakeContext, tmp_path: Path
) -> None:
    def drain_fails(_: object) -> RegisterResult:
        raise OSError("dreno falhou")

    col = FakeCollection(
        streams_during_sync=True,
        pgid=777,
        script={"finish_registration": [drain_fails]},
    )
    with pytest.raises(OSError, match="dreno falhou"):
        drive_round(col, ctx, workdir=tmp_path)
    assert ctx.lock.stream_pgid == 777


def test_the_sequential_flow_has_nothing_to_drain_when_the_round_raises(
    ctx: FakeContext, tmp_path: Path
) -> None:
    def boom(_: object) -> StepResult:
        raise RuntimeError("falha no check")

    col = FakeCollection(streams_during_sync=False, script={"check": [boom]})
    with pytest.raises(RuntimeError):
        drive_round(col, ctx, workdir=tmp_path)
    assert col.calls == ["check"]


# --- registro concorrente como passo em segundo plano --------------------------


def test_streaming_registration_runs_as_a_background_step(
    ctx: FakeContext, tmp_path: Path
) -> None:
    col = FakeCollection(streams_during_sync=True, spawn=True)
    seen: list[tuple[int | None, bool]] = []

    def during_sync(c: FakeContext) -> SyncResult:
        step = c.handles[0]
        seen.append((c.lock.stream_pgid, step.outcome is None))
        return SyncResult(0, total=1, succeeded=1)

    col.script["sync"] = [during_sync]
    out = drive_round(col, ctx, workdir=tmp_path)
    (step,) = ctx.handles
    assert seen == [(step.pgid, True)]  # a trava guardou o pgid do passo real
    assert step.pgid not in (None, os.getpgrp())
    assert ctx.lock.history == [step.pgid, None]
    assert out.registered.exit_code == 0
    assert step.outcome is not None and step.outcome.exit_code == 0
    assert ctx.tracker.active() == []


# --- queda no meio -----------------------------------------------------------------


def _run_child(tmp_path: Path, collection: dict[str, object]) -> int:
    spec = {
        "target": "support.fake_collection:drive_in_child",
        "collection": collection,
        "args": {"source": "fonte-a", "workdir": str(tmp_path)},
    }
    spec_file = tmp_path / "spec.json"
    spec_file.write_text(json.dumps(spec), encoding="utf-8")
    script = TESTS_DIR / "support" / "run_in_child.py"
    done = subprocess.run(
        [sys.executable, str(script), str(spec_file)],
        capture_output=True,
        timeout=120,
        check=False,
    )
    return done.returncode


def test_kill_between_start_and_finish_then_resume(
    ctx: FakeContext, tmp_path: Path
) -> None:
    journal = tmp_path / "diario.txt"
    code = _run_child(
        tmp_path,
        {
            "streams_during_sync": True,
            "crash_after": "start_registration",
            "journal": str(journal),
        },
    )
    assert code == -signal.SIGKILL
    assert journal.read_text().split() == ["start_registration"]

    # Retomada: a coleta registra o que está em disco, sem estado guardado.
    col = FakeCollection(streams_during_sync=True, journal=journal)
    handle = col.start_registration(ctx)
    result = col.finish_registration(handle, drain_seconds=600)
    assert isinstance(result, RegisterResult) and result.exit_code == 0
    assert journal.read_text().split() == [
        "start_registration",
        "start_registration",
        "finish_registration",
    ]


def test_kill_during_sync_leaves_the_journal_to_the_sync(tmp_path: Path) -> None:
    journal = tmp_path / "diario.txt"
    code = _run_child(
        tmp_path,
        {
            "streams_during_sync": True,
            "crash_after": "sync",
            "journal": str(journal),
        },
    )
    assert code == -signal.SIGKILL
    assert journal.read_text().split() == [
        "start_registration",
        "check",
        "plan",
        "sync",
    ]


def test_child_without_crash_exits_clean(tmp_path: Path) -> None:
    assert _run_child(tmp_path, {"streams_during_sync": False}) == 0


# --- coleta ausente e carregador ---------------------------------------------------


@pytest.fixture
def cfg(tmp_path: Path):
    return parse_config(
        {
            "versao": 1,
            "host": {"id": "a3f9c21b"},
            "dados": {"pasta": str(tmp_path / "dados")},
            "fontes": {"fonte-a": {"papel": ["coletar"]}},
        }
    )


def test_unavailable_collection_raises_the_documented_message(
    ctx: FakeContext, tmp_path: Path
) -> None:
    col = UnavailableCollection()
    assert col.streams_during_sync is False
    calls: list[Callable[[], object]] = [
        lambda: col.check(ctx, out=tmp_path / "a"),
        lambda: col.plan(ctx, raw_plan=tmp_path / "a", plan=tmp_path / "b"),
        lambda: col.start_registration(ctx),
        lambda: col.sync(ctx, Full()),
        lambda: col.finish_registration(object(), drain_seconds=1),  # type: ignore[arg-type]
        lambda: col.register(ctx),
        lambda: col.send_replica(ctx),
        lambda: col.fetch_missing(ctx, []),
        col.require,
        lambda: require_collection(col),
    ]
    for call in calls:
        with pytest.raises(CollectionUnavailable, match=UNAVAILABLE_MESSAGE):
            call()


def test_require_accepts_a_real_collection() -> None:
    require_collection(FakeCollection())


def test_load_without_entry_points_is_unavailable(cfg) -> None:
    col = load_collection(cfg, FakeSource("fonte-a"), entry_points=lambda: ())
    assert isinstance(col, UnavailableCollection)


def _ep(name: str, value: str) -> metadata.EntryPoint:
    return metadata.EntryPoint(name, value, "quantilica.runner.collection")


def test_load_uses_the_default_entry_point(cfg) -> None:
    eps = [
        _ep("outra", "nao.existe:x"),
        _ep("default", "support.fake_collection:make_fake"),
    ]
    col = load_collection(cfg, FakeSource("fonte-a"), entry_points=lambda: eps)
    assert isinstance(col, FakeCollection)


def test_load_ignores_entry_points_with_other_names(cfg) -> None:
    eps = [_ep("outra", "support.fake_collection:make_fake")]
    col = load_collection(cfg, FakeSource("fonte-a"), entry_points=lambda: eps)
    assert isinstance(col, UnavailableCollection)


def test_load_with_the_real_group_finds_nothing_in_this_package(cfg) -> None:
    col = load_collection(cfg, FakeSource("fonte-a"))
    assert isinstance(col, UnavailableCollection)
