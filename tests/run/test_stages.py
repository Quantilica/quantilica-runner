"""Etapas de preparo, trava, disco e resumo, e o que o pipeline faz com elas."""

from __future__ import annotations

import dataclasses
import errno
import json
import os
import sys
import time
import types
from pathlib import Path
from typing import Any

import pytest
from support.fake_collection import FakeCollection
from support.round_world import (
    GENERATION_ID,
    World,
    make_world,
)

from quantilica.runner import sources
from quantilica.runner.collection import StepResult, SyncResult
from quantilica.runner.locks import RoundLock
from quantilica.runner.run import RunOptions, exitcodes
from quantilica.runner.run.context import RoundContext, StageResult
from quantilica.runner.run.pipeline import EXTERNAL, ORDER


def world(tmp_path: Path, collection: Any = None, **kw: Any) -> World:
    return make_world(
        tmp_path, collection=collection if collection else FakeCollection(), **kw
    )


def test_round_runs_the_stages_in_order(tmp_path: Path) -> None:
    fake = FakeCollection()
    w = world(tmp_path, fake)
    assert w.run() == 0
    assert fake.calls == ["check", "plan", "sync", "register"]
    summary = w.last_summary()
    assert summary["resultado"] == "ok"
    assert summary["retomada"] is False
    assert summary["geracao"] == GENERATION_ID
    assert summary["pool"] == "network-light"
    assert list(summary["etapas"]) == [
        "preparo", "trava", "disco", "coleta", "registro", "conversao", "publicacao",
        "resumo",
    ]  # fmt: skip
    assert summary["etapas"]["conversao"]["estado"] == "pulada"
    assert w.active() is None
    assert w.folders.last_end("rtn").exists()
    # resultado ok com saída 0 apaga o log
    assert not list(w.folders.logs("rtn").glob("*.log"))
    assert [name for name, _ in ORDER][:3] == ["preparo", "trava", "disco"]


def test_every_stage_is_recorded_when_it_starts_and_ends(tmp_path: Path) -> None:
    seen: dict[str, Any] = {}

    def watching(ctx: RoundContext) -> StageResult:
        seen["during"] = json.loads(
            ctx.folders.active_round("rtn").read_text(encoding="utf-8")
        )
        return StageResult(0)

    w = world(tmp_path, stages={"coleta": watching})
    assert w.run() == 0
    during = seen["during"]
    assert during["etapas"]["coleta"]["estado"] == "executando"
    assert during["etapas"]["trava"]["estado"] == "ok"
    assert during["etapas"]["preparo"]["estado"] == "ok"
    assert during["estado"] == "executando"
    assert during["geracao"] == GENERATION_ID
    assert during["pid"] == os.getpid()


def test_unavailable_collection_exits_78_with_the_message(tmp_path: Path) -> None:
    messages: list[str] = []
    w = make_world(tmp_path, collection=None, echo=messages.append)
    assert w.run() == 78
    assert any("entra numa versão posterior" in m for m in messages)
    assert w.last_summary()["resultado"] == "falhou"


def test_converter_only_source_needs_no_collection(tmp_path: Path) -> None:
    def convert(ctx: RoundContext) -> StageResult:
        return StageResult(0)

    w = make_world(
        tmp_path, collection=None, roles=("converter",), stages={"conversao": convert}
    )
    assert w.run() == 0
    etapas = w.last_summary()["etapas"]
    assert etapas["coleta"]["estado"] == "pulada"
    assert etapas["conversao"]["estado"] == "ok"


def test_full_disk_postpones(tmp_path: Path) -> None:
    fake = FakeCollection()
    w = world(tmp_path, fake, free_fn=lambda _p: 1_000_000_000)
    assert w.run() == 75
    summary = w.last_summary()
    assert summary["resultado"] == "adiada"
    assert summary["etapas"]["disco"]["motivo"] == "disco"
    assert fake.calls == []
    assert w.active() is None
    assert w.services.ledger is not None


def test_prepare_refuses_cross_device(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    messages: list[str] = []

    def refuse(*_a: object, **_k: object) -> None:
        raise OSError(errno.EXDEV, "Invalid cross-device link")

    w = world(tmp_path, echo=messages.append)
    monkeypatch.setattr(os, "link", refuse)
    assert w.run() == 78
    assert any("depósito" in m or "visão" in m for m in messages)
    view = w.folders.view("rtn")
    assert not any(view.iterdir())  # nem link simbólico nem cópia


def test_source_with_other_subdir_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = dict(sources.load_sources())
    table["rtn"] = dataclasses.replace(table["rtn"], subpasta_bruto="outra")
    monkeypatch.setattr(sources, "load_sources", lambda: table)
    messages: list[str] = []
    w = world(tmp_path, echo=messages.append)
    assert w.run() == 78
    assert any("outra" in m for m in messages)
    assert not w.summaries()


def test_unknown_source_and_source_missing_from_the_config(tmp_path: Path) -> None:
    w = world(tmp_path)
    from quantilica.runner.run import run_source

    assert run_source(w.cfg, "nao-existe", services=w.services) == 78
    assert run_source(w.cfg, "anac", services=w.services) == 78


def test_restricted_source_without_acceptance_is_refused(tmp_path: Path) -> None:
    from quantilica.runner.config import parse_config
    from quantilica.runner.run import run_source

    cfg = parse_config(
        {
            "versao": 1,
            "dados": {"pasta": str(tmp_path / "dados")},
            "fontes": {"b3": {"papel": ["coletar"]}},
        }
    )
    w = world(tmp_path)
    assert run_source(cfg, "b3", services=w.services) == 78


def test_apaga_local_needs_a_streaming_collection(tmp_path: Path) -> None:
    messages: list[str] = []
    w = world(tmp_path, limites={"apaga_local": True}, echo=messages.append)
    assert w.run() == 78
    assert any("apaga_local" in m for m in messages)


def test_memory_over_the_machine_ceiling_is_refused(tmp_path: Path) -> None:
    w = world(tmp_path, meminfo=lambda: 2**30)
    assert w.run() == 78


def test_stacked_trigger_is_skipped_but_manual_start_is_not(tmp_path: Path) -> None:
    fake = FakeCollection()
    now = 1_800_000_000.0
    w = world(tmp_path, fake, environ={"TRIGGER_UNIT": "x.service"}, clock=lambda: now)
    w.folders.last_end("rtn").parent.mkdir(parents=True, exist_ok=True)
    w.folders.last_end("rtn").write_text(f"{now - 120:.0f}\n", encoding="utf-8")
    assert w.run() == 0
    assert w.last_summary()["resultado"] == "pulada"
    assert fake.calls == []
    # fora do temporizador a guarda não vale
    manual = world(tmp_path / "m", fake, clock=lambda: now)
    manual.folders.last_end("rtn").parent.mkdir(parents=True, exist_ok=True)
    manual.folders.last_end("rtn").write_text(f"{now - 120:.0f}\n", encoding="utf-8")
    assert manual.run() == 0
    assert fake.calls == ["check", "plan", "sync", "register"]
    # e passados dez minutos o temporizador também segue
    late = world(tmp_path / "l", fake, environ={"TRIGGER_UNIT": "x"}, clock=lambda: now)
    late.folders.last_end("rtn").parent.mkdir(parents=True, exist_ok=True)
    late.folders.last_end("rtn").write_text(f"{now - 700:.0f}\n", encoding="utf-8")
    assert late.run() == 0
    assert late.last_summary()["resultado"] == "ok"


def test_missing_generation_and_python_mismatch(tmp_path: Path) -> None:
    w = world(tmp_path / "a", generation=False)
    assert w.run() == 78
    other = world(tmp_path / "b", python_version=(3, 0, 1))
    assert other.run() == 1


def test_round_in_another_generation_reexecs_once(tmp_path: Path) -> None:
    calls: list[tuple[list[str], dict[str, str]]] = []

    def reexec(argv: Any, env: Any) -> int:
        calls.append((list(argv), dict(env)))
        # a trava da rodada já foi solta: dá para a atualização tomar exclusiva
        held = RoundLock(w.folders).acquire_exclusive()
        assert not isinstance(held, type(None))
        getattr(held, "release", lambda: None)()
        return 0

    w = world(
        tmp_path,
        prefix=tmp_path / "outro-venv",
        reexec=reexec,
        environ={"LANG": "C.UTF-8", "PYTHONPATH": "/x"},
    )
    fake = w.services.collection
    notified: list[bool] = []
    opts = RunOptions(
        plano="desligado", saida_json=True, ao_reexecutar=lambda: notified.append(True)
    )
    assert w.run(opts) == 0
    assert notified == [True]
    argv, env = calls[0]
    assert "--json" in argv
    assert argv[0].endswith(f"{GENERATION_ID}/venv/bin/quantilica")
    assert argv[1:4] == ["runner", "run", "rtn"]
    assert "--plano" in argv
    assert env["QUANTILICA_RUNNER_REEXEC"] == "1"
    assert "PYTHONPATH" not in env
    assert fake is not None and fake.calls == []  # type: ignore[attr-defined]
    assert not w.summaries()  # o resumo é do processo da geração


def test_second_mismatch_after_reexec_exits_75(tmp_path: Path) -> None:
    w = world(
        tmp_path,
        prefix=tmp_path / "outro-venv",
        environ={"LANG": "C.UTF-8", "QUANTILICA_RUNNER_REEXEC": "1"},
    )
    assert w.run() == 75


def test_sem_geracao_runs_in_the_current_process(tmp_path: Path) -> None:
    w = world(tmp_path, prefix=tmp_path / "outro-venv")
    assert w.run(RunOptions(sem_geracao=True)) == 0


def test_partial_sync_continues_and_ends_3(tmp_path: Path) -> None:
    fake = FakeCollection(script={"sync": [SyncResult(3, total=2, succeeded=1)]})
    w = world(tmp_path, fake)
    assert w.run() == 3
    assert fake.calls[-1] == "register"
    assert w.last_summary()["resultado"] == "parcial"


def test_failed_sync_still_runs_the_register_stage(tmp_path: Path) -> None:
    fake = FakeCollection(script={"sync": [SyncResult(1)]})
    w = world(tmp_path, fake)
    assert w.run() == 1
    assert fake.calls[-1] == "register"
    summary = w.last_summary()
    assert summary["resultado"] == "falhou"
    assert summary["classe"] == "GENERIC_FAILURE"
    # a falha move o log para logs/falhas
    assert list(w.folders.failure_logs.glob("rtn_*.log")) or summary["log"] is None


def test_a_stage_that_raises_becomes_exit_1_and_still_summarizes(
    tmp_path: Path,
) -> None:
    def boom(ctx: RoundContext) -> StageResult:
        raise RuntimeError("explodiu")

    w = world(tmp_path, stages={"coleta": boom})
    assert w.run() == 1
    summary = w.last_summary()
    assert summary["etapas"]["coleta"]["estado"] == "falhou"
    assert "registro" not in summary["etapas"]
    assert list(w.folders.failure_logs.glob("rtn_*.log"))


def test_unknown_exit_codes_are_normalised(tmp_path: Path) -> None:
    w = world(tmp_path, stages={"coleta": lambda ctx: StageResult(127)})
    assert w.run() == 1


def test_missing_stage_module_exits_78(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(EXTERNAL, "conversao", ("modulo_que_nao_existe", "f"))
    w = make_world(tmp_path, collection=None, roles=("converter",), stages={})
    w.services.stages = {}
    assert w.run() == 78


def test_stage_modules_are_loaded_by_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = types.ModuleType("quantilica.runner.run.stages_sonda")
    module.stage_conversao = lambda ctx: StageResult(0, data={"visto": True})  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "quantilica.runner.run.stages_sonda", module)
    monkeypatch.setitem(EXTERNAL, "conversao", ("stages_sonda", "stage_conversao"))
    w = make_world(tmp_path, collection=None, roles=("converter",))
    w.services.stages = {}
    assert w.run() == 0
    assert w.summaries()[0]["etapas"]["conversao"]["estado"] == "ok"


def test_run_step_shares_log_tracker_and_interrupt_mark(tmp_path: Path) -> None:
    captured: dict[str, Any] = {}

    def coleta(ctx: RoundContext) -> StageResult:
        outcome = ctx.run_step(
            [sys.executable, "-c", "print('ola do passo')"], name="passo"
        )
        handle = ctx.start_step(
            [sys.executable, "-c", "import time; time.sleep(60)"], name="fundo"
        )
        captured["tracked"] = [s.name for s in ctx.tracker.active()]
        ctx.interrupted.set()
        ended = handle.wait(30)
        assert ended is not None
        captured["interrupted"] = ended.interrupted
        captured["exit"] = outcome.exit_code
        captured["log"] = ctx.log_path.read_text(encoding="utf-8")
        return StageResult(0)

    w = world(tmp_path, stages={"coleta": coleta})
    w.run()
    assert captured["exit"] == 0
    assert captured["tracked"] == ["fundo"]
    assert captured["interrupted"] is True
    assert "ola do passo" in captured["log"]


def test_context_env_is_clean_and_executables_come_from_the_generation(
    tmp_path: Path,
) -> None:
    captured: dict[str, Any] = {}

    def coleta(ctx: RoundContext) -> StageResult:
        captured["env"] = ctx.env()
        captured["exe"] = ctx.executable("python")
        captured["caps"] = ctx.capabilities
        return StageResult(0)

    w = make_world(
        tmp_path,
        collection=FakeCollection(),
        stages={"coleta": coleta},
        environ={
            "LANG": "pt_BR.UTF-8",
            "PYTHONPATH": "/x",
            "VIRTUAL_ENV": "/y",
            "UV_PROJECT_ENVIRONMENT": "/z",
            "HOME": "/h",
        },
        fonte={"ambiente": {"EXTRA": "1"}},
    )
    assert w.run() == 0
    env = captured["env"]
    assert env["LANG"] == "pt_BR.UTF-8" and env["HOME"] == "/h" and env["EXTRA"] == "1"
    assert not {"PYTHONPATH", "VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT"} & set(env)
    assert env["QUANTILICA_RUNNER_RUN_UID"] == w.last_summary()["run_uid"]
    assert captured["exe"] == str(
        w.folders.geracoes / GENERATION_ID / "venv/bin/python"
    )


def test_failed_round_is_retried_through_the_scheduler(tmp_path: Path) -> None:
    fake = FakeCollection(script={"sync": [SyncResult(1)]})
    w = world(
        tmp_path,
        fake,
        repeticao={"ativa": True, "categorias": ["GENERIC_FAILURE"], "apos": "3h"},
        environ={"LANG": "C.UTF-8", "QUANTILICA_RUNNER_CONFIG": "/etc/quantilica.toml"},
    )
    assert w.run() == 1
    assert w.scheduler is not None
    (call,) = w.scheduler.calls
    assert call["unit"].startswith("quantilica-repeticao-rtn-")
    assert call["argv"][0].endswith("geracoes/atual/venv/bin/quantilica")
    assert call["argv"][1:] == ["runner", "run", "rtn"]
    assert call["env"]["QUANTILICA_RUNNER_DIA_ORIGEM"] == call["unit"].split("-")[-2]
    assert "MemoryMax" in call["properties"]
    assert w.last_summary()["repeticao"]["proxima"] == call["unit"]


@pytest.mark.parametrize("code", [124, 143, 20])
def test_timeout_signal_and_rebuild_are_never_retried(
    tmp_path: Path, code: int
) -> None:
    w = world(
        tmp_path,
        stages={"coleta": lambda ctx: StageResult(code, signal=None, stop=True)},
        repeticao={
            "ativa": True,
            "categorias": ["GENERIC_FAILURE", "TIMEOUT", "SIGNALED"],
        },
    )
    w.run()
    assert w.scheduler is not None and w.scheduler.calls == []


def test_ledger_run_is_closed_by_the_summary(tmp_path: Path) -> None:
    def coleta(ctx: RoundContext) -> StageResult:
        ctx.ledger_run_open = True
        return StageResult(0)

    w = world(tmp_path, stages={"coleta": coleta})
    assert w.run() == 0
    assert w.ledger.closed_runs == [(w.last_summary()["run_uid"], "success")]


def test_embedded_ledger_is_opened_with_the_host_key_scope(tmp_path: Path) -> None:
    holder: dict[str, Any] = {}

    def coleta(ctx: RoundContext) -> StageResult:
        holder["type"] = type(ctx.ledger).__name__
        holder["holder"] = getattr(ctx.ledger, "holder", None)
        return StageResult(0)

    w = world(tmp_path, stages={"coleta": coleta}, ledger=None)
    assert w.run() == 0
    assert holder == {"type": "EmbeddedLedgerAccess", "holder": "a3f9c21b"}
    assert w.folders.ledger_db.exists()


def test_exit_code_enum_is_returned(tmp_path: Path) -> None:
    w = world(tmp_path)
    from quantilica.runner.run import run_source

    result = run_source(w.cfg, "rtn", services=w.services)
    assert isinstance(result, exitcodes.ExitCode) and result == exitcodes.OK
    assert time.time() > 0
    assert StepResult(0).exit_code == 0


def test_the_run_package_entry_does_not_reach_the_ledger() -> None:
    from test_boundaries import PACKAGE_ROOT, _closure_reaches_ledger

    for module in (
        "quantilica.runner.run",
        "quantilica.runner.run.exitcodes",
        "quantilica.runner.run.summary",
    ):
        assert _closure_reaches_ledger(PACKAGE_ROOT, module) is None


def test_disk_abort_ends_the_round_with_75(tmp_path: Path) -> None:
    seen: dict[str, Any] = {}

    def coleta(ctx: RoundContext) -> StageResult:
        assert ctx.watchdog is not None
        seen["tracker"] = ctx.watchdog.tracker is ctx.tracker
        ctx.watchdog.aborted_by_disk = True
        ctx.abort.set()
        return StageResult(143, stop=True)

    w = make_world(
        tmp_path,
        collection=FakeCollection(streams_during_sync=True),
        stages={"coleta": coleta},
        limites={"apaga_local": True},
    )
    assert w.run() == 75
    assert seen["tracker"] is True
    summary = w.last_summary()
    assert summary["resultado"] == "adiada"
    assert summary["classe"] == "LOCAL_INFRA"


def test_the_watchdog_exists_only_with_apaga_local_and_a_streaming_collection(
    tmp_path: Path,
) -> None:
    seen: list[bool] = []

    def coleta(ctx: RoundContext) -> StageResult:
        seen.append(ctx.watchdog is not None)
        return StageResult(0)

    for index, (apaga, streams) in enumerate(
        [(False, True), (False, False), (True, True)]
    ):
        w = make_world(
            tmp_path / str(index),
            collection=FakeCollection(streams_during_sync=streams),
            stages={"coleta": coleta, "registro": lambda ctx: StageResult(0)},
            limites={"apaga_local": apaga},
        )
        assert w.run() == 0
    assert seen == [False, False, True]
