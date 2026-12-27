"""Etapa de conversão: slot, concessão, visão, decisão, retomada e filho do build."""

from __future__ import annotations

import dataclasses
import fcntl
import json
import os
import signal
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from support.convert_world import (
    SOURCE,
    ConvertWorld,
    make_convert_world,
)
from support.fake_collection import FakeCollection

from quantilica.runner import build
from quantilica.runner.build import BuildResult, BuildState, BuildStatus
from quantilica.runner.collection import FetchResult
from quantilica.runner.locks import SourceLock
from quantilica.runner.run import RunOptions, state
from quantilica.runner.run import stages_convert as convert
from quantilica.runner.run.context import RoundContext
from quantilica.runner.view import ViewReport

PATIENCE = 90.0
APPROVED_AUDIT = {"ok": True, "publicacao": {SOURCE: {"resultado": "publicado"}}}

Scripted = BuildResult | Callable[[RoundContext, build.BuildInput], BuildResult]


def approved(**over: Any) -> BuildResult:
    values: dict[str, Any] = {
        "status": BuildStatus.APPROVED,
        "exit_code": 0,
        "reason": "auditoria aprovada",
        "build_done": True,
        "audit_ok": True,
        "summary": {},
        "audit": APPROVED_AUDIT,
    }
    values.update(over)
    return BuildResult(**values)


def failed(status: BuildStatus, code: int, **over: Any) -> BuildResult:
    values: dict[str, Any] = {
        "status": status,
        "exit_code": code,
        "reason": f"falha {status}",
        "build_done": False,
        "audit_ok": False,
    }
    values.update(over)
    return BuildResult(**values)


def write_state(ctx: RoundContext, request: build.BuildInput) -> None:
    """O que o ``run_build`` de verdade grava quando a auditoria é aprovada."""
    recorded = BuildState(
        assinatura=request.view.signature,
        pendentes=request.view.pending,
        snapshot=request.snapshot,
        build_run_id=request.build_run_id,
    )
    build.write_json_atomic(ctx.folders.build_state(SOURCE), recorded.to_json())


class Script:
    """Troca ``build.run_build`` por saídas roteirizadas e guarda o que recebeu."""

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, *results: Scripted | None
    ) -> None:
        self.results = list(results)
        self.requests: list[build.BuildInput] = []
        self.slots: list[str | None] = []
        monkeypatch.setattr(build, "run_build", self)

    def __call__(
        self, ctx: RoundContext, request: build.BuildInput, **_: Any
    ) -> BuildResult:
        self.requests.append(request)
        self.slots.append(ctx.slot.pool if ctx.slot is not None else None)
        item = self.results.pop(0) if len(self.results) > 1 else self.results[0]
        if item is None:
            write_state(ctx, request)
            return approved()
        return item(ctx, request) if callable(item) else item


def new_world(
    tmp_path: Path,
    *,
    roles: tuple[str, ...] = ("converter",),
    files: tuple[str, ...] = ("a.csv",),
    **kw: Any,
) -> ConvertWorld:
    w = make_convert_world(tmp_path, roles=roles, **kw)
    for name in files:
        w.add(name)
    return w


def locked(path: Path) -> bool:
    """Verdadeiro se alguém segura ``flock`` exclusivo em ``path``."""
    with path.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(handle, fcntl.LOCK_UN)
        return False


# --- slot, execução e concessão ----------------------------------------------------


def test_the_collect_slot_is_released_and_a_cpu_analysis_slot_is_taken(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path, roles=("coletar", "converter"), collection=FakeCollection())
    folders = w.world.folders
    seen: dict[str, bool] = {}

    def probe(ctx: RoundContext, request: build.BuildInput) -> BuildResult:
        seen["cpu"] = locked(folders.pool_slot("cpu-analysis", 0))
        seen["coleta"] = any(
            locked(folders.pool_slot("network-light", n)) for n in range(2)
        )
        write_state(ctx, request)
        return approved()

    script = Script(monkeypatch, probe)
    assert w.world.run() == 0
    assert seen == {"cpu": True, "coleta": False}
    assert script.slots == ["cpu-analysis"]
    # ao fim da etapa o slot de conversão também foi solto
    assert not locked(folders.pool_slot("cpu-analysis", 0))


def test_queue_timeout_for_the_conversion_slot_exits_75(tmp_path: Path) -> None:
    from quantilica.runner.pools import HeldSlot, PoolSlots

    w = new_world(tmp_path, limites={"espera": {"cpu-analysis": "1h"}})
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    w.world.services.monotonic = lambda: now[0]
    w.world.services.sleep = sleep
    held = PoolSlots(w.world.folders, "cpu-analysis", 1, 0.0).acquire()
    assert isinstance(held, HeldSlot)
    try:
        assert w.world.run() == 75
    finally:
        held.release()
    summary = w.last_summary()
    assert summary["etapas"]["conversao"]["motivo"] == "fila"
    assert summary["resultado"] == "pulada"
    assert w.ledger.acquired == []


def test_the_run_is_opened_and_closed_in_the_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    Script(monkeypatch, None)
    assert w.world.run() == 0
    uid = w.last_summary()["run_uid"]
    assert w.ledger.opened == [uid]
    assert w.ledger.closed_runs == [(uid, "success")]


def test_the_lease_is_taken_with_the_host_and_released(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    during: list[dict[str, str]] = []

    def probe(ctx: RoundContext, request: build.BuildInput) -> BuildResult:
        during.append(dict(w.ledger.leases))
        write_state(ctx, request)
        return approved()

    Script(monkeypatch, probe)
    assert w.world.run() == 0
    assert during == [{"lake:build:rtn": w.ledger.holder}]
    assert w.ledger.released == ["lake:build:rtn"]
    assert w.ledger.leases == {}


def test_the_lease_is_released_when_the_build_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)

    def boom(ctx: RoundContext, request: build.BuildInput) -> BuildResult:
        raise RuntimeError("explodiu")

    Script(monkeypatch, boom)
    assert w.world.run() == 1
    assert w.ledger.released == ["lake:build:rtn"]
    assert w.ledger.leases == {}
    assert w.last_summary()["resultado"] == "falhou"


def test_a_lease_held_by_another_owner_postpones_with_75(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    w.ledger.leases["lake:build:rtn"] = "outro-host"
    script = Script(monkeypatch, None)
    assert w.world.run() == 75
    assert script.requests == []
    summary = w.last_summary()
    assert summary["resultado"] == "adiada"
    assert summary["etapas"]["conversao"]["motivo"] == "concessao"
    assert w.ledger.released == []  # não solta o que não é dela
    assert w.ledger.leases == {"lake:build:rtn": "outro-host"}


def test_the_lease_is_renewed_every_third_of_its_ttl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    monkeypatch.setattr(convert, "LEASE_TTL", 3)  # renova a cada 1 s

    def wait_for_renewals(ctx: RoundContext, request: build.BuildInput) -> BuildResult:
        end = time.monotonic() + PATIENCE
        while len(w.ledger.renewed) < 2 and time.monotonic() < end:
            time.sleep(0.05)
        write_state(ctx, request)
        return approved()

    Script(monkeypatch, wait_for_renewals)
    assert w.world.run() == 0
    assert len(w.ledger.renewed) >= 2
    assert set(w.ledger.renewed) == {"lake:build:rtn"}
    count = len(w.ledger.renewed)
    time.sleep(1.5)  # nada renova depois do fim da etapa
    assert len(w.ledger.renewed) == count


# --- visão, ausentes e adulterados --------------------------------------------------


def test_the_view_is_not_built_while_the_collection_is_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[bool] = []
    w: ConvertWorld

    def sync_probe(ctx: Any) -> Any:
        seen.append(any((w.world.folders.view_root / SOURCE).rglob("*")))
        from quantilica.runner.collection import SyncResult

        return SyncResult(0, total=1, succeeded=1)

    fake = FakeCollection(script={"sync": [sync_probe]})
    w = new_world(tmp_path, roles=("coletar", "converter"), collection=fake)
    Script(monkeypatch, None)
    assert w.world.run() == 0
    assert seen == [False]
    assert (w.world.folders.view_root / SOURCE / "a.csv").exists()


def test_a_round_that_cannot_take_the_source_lock_builds_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    script = Script(monkeypatch, None)
    held = SourceLock(w.world.folders, SOURCE, command="outro").acquire()
    try:
        assert w.world.run() == 0
    finally:
        held.release()  # type: ignore[union-attr]
    assert script.requests == []
    assert w.last_summary()["resultado"] == "pulada"
    assert not (w.world.folders.view_root / SOURCE / "a.csv").exists()


def test_a_missing_file_without_replica_fails_with_exit_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeCollection()
    w = new_world(tmp_path, collection=fake)
    (w.raw / "a.csv").unlink()
    script = Script(monkeypatch, None)
    assert w.world.run() == 1
    assert fake.calls == []
    assert script.requests == []
    summary = w.last_summary()
    assert summary["visao"]["ausentes"] == 1
    assert "sem objeto no depósito" in summary["etapas"]["conversao"]["detalhe"]
    assert summary["etapas"]["resumo"]["estado"] == "ok"
    assert summary["log"] is not None


def _with_replica(tmp_path: Path, fake: FakeCollection) -> ConvertWorld:
    w = new_world(tmp_path, collection=fake)
    replica = dataclasses.replace(w.world.cfg.replica, destino="remoto:pasta")
    w.world.cfg = dataclasses.replace(w.world.cfg, replica=replica)
    return w


def test_fetch_missing_brings_the_file_and_the_round_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def bring(ctx: Any) -> FetchResult:
        (w.raw / "a.csv").write_bytes(b"conteudo de a.csv")
        return FetchResult(0, fetched=1)

    fake = FakeCollection(script={"fetch_missing": [bring]})
    w = _with_replica(tmp_path, fake)
    (w.raw / "a.csv").unlink()
    script = Script(monkeypatch, None)
    assert w.world.run() == 0
    assert fake.calls == ["fetch_missing"]
    assert len(script.requests) == 1
    assert w.last_summary()["visao"]["ausentes"] == 0


def test_a_fetch_that_leaves_files_missing_fails_with_exit_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeCollection(script={"fetch_missing": [FetchResult(0, fetched=0)]})
    w = _with_replica(tmp_path, fake)
    (w.raw / "a.csv").unlink()
    script = Script(monkeypatch, None)
    assert w.world.run() == 1
    assert fake.calls == ["fetch_missing"]
    assert script.requests == []


def test_a_tampered_object_reproves_the_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    report = ViewReport("s", 0, 0, 0, 0, 0, tampered=("rtn/a.csv",))
    monkeypatch.setattr(convert, "build_view", lambda *a, **k: report)
    script = Script(monkeypatch, None)
    assert w.world.run() == 1
    assert script.requests == []
    assert w.last_summary()["visao"]["adulterados"] == 1


# --- decisão -----------------------------------------------------------------------


def test_unchanged_skips_the_build_and_records_the_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    script = Script(monkeypatch, None)
    assert w.world.run() == 0
    assert w.world.run() == 0
    assert len(script.requests) == 1
    summary = w.last_summary()
    assert summary["etapas"]["conversao"]["estado"] == "pulada"
    assert summary["etapas"]["conversao"]["motivo"] == "sem_mudanca"
    assert summary["build"]["decisao"] == "unchanged"
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.verificado_em is not None


def test_the_summary_carries_the_view_and_the_build_blocks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path, files=("a.csv", "b.csv"))
    w.add("c.csv", verified=False)
    Script(monkeypatch, None)
    assert w.world.run() == 0
    summary = w.last_summary()
    assert summary["visao"]["arquivos"] == 2
    assert summary["visao"]["pendentes"] == 1
    assert summary["build"]["decisao"] == "incremental"
    assert summary["build"]["auditoria"] == "publicado"
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.pendentes == 1


def test_the_state_before_the_build_is_cleared_on_approval(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    folders = w.world.folders

    def with_before(ctx: RoundContext, request: build.BuildInput) -> BuildResult:
        build.write_before(folders, SOURCE)
        write_state(ctx, request)
        return approved()

    Script(monkeypatch, with_before)
    assert w.world.run() == 0
    assert not build.before_path(folders, SOURCE).exists()


@pytest.mark.parametrize(
    ("status", "code", "result"),
    [
        (BuildStatus.TIMEOUT, 124, "timeout"),
        (BuildStatus.FAILED, 1, "falhou"),
        (BuildStatus.REJECTED, 1, "falhou"),
        (BuildStatus.DISK, 75, "adiada"),
    ],
)
def test_build_failures_set_the_round_exit_code(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    status: BuildStatus,
    code: int,
    result: str,
) -> None:
    w = new_world(tmp_path)
    Script(monkeypatch, failed(status, code))
    assert w.world.run() == code
    summary = w.last_summary()
    assert summary["resultado"] == result
    assert not w.world.folders.build_state(SOURCE).exists()
    assert w.ledger.closed_runs[-1][1] == "failed"


# --- tabela de retomada ------------------------------------------------------------


def lake_run(lake: Path, run_id: str, *events: str) -> None:
    folder = lake / ".build"
    folder.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps({"event": event}) for event in events]
    (folder / f"{run_id}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")


def fake_ctx(prior: dict[str, Any] | None) -> Any:
    return SimpleNamespace(
        run_uid="U", previous_data=lambda stage: prior if prior is not None else {}
    )


@pytest.mark.parametrize(
    ("prior", "run", "force", "resuming", "expected"),
    [
        # nada gravado: rodada nova
        (None, None, False, True, ("U-1", 1, False, False)),
        # a retomada não vale: ignora o que havia
        ({"build_run_id": "U-1"}, None, False, False, ("U-1", 1, False, False)),
        # concluído: vai à auditoria no mesmo run
        (
            {"build_run_id": "U-1", "build_concluido": True, "build_force": True},
            None,
            False,
            True,
            ("U-1", 1, True, True),
        ),  # fmt: skip
        # run completo no lake, sem relatório gravado
        (
            {"build_run_id": "U-1", "build_tentativa": 1},
            ["run_start", "run_complete"],
            False,
            True,
            ("U-1", 1, False, True),
        ),  # fmt: skip
        # incremental interrompido: mesmo run, sem force
        (
            {"build_run_id": "U-1", "build_tentativa": 1},
            ["run_start", "task"],
            False,
            True,
            ("U-1", 1, False, False),
        ),  # fmt: skip
        # reconstrução interrompida: o analytics retoma o mesmo run com force
        (
            {"build_run_id": "U-1", "build_tentativa": 1, "build_force": True},
            ["run_start", "task"],
            False,
            True,
            ("U-1", 1, True, False),
        ),  # fmt: skip
        (
            {"build_run_id": "U-2", "build_tentativa": 2, "build_force": True},
            None,
            False,
            True,
            ("U-2", 2, True, False),
        ),  # fmt: skip
        # incremental interrompido, mas a decisão agora é reconstruir
        (
            {"build_run_id": "U-1", "build_tentativa": 1},
            ["run_start"],
            True,
            True,
            ("U-2", 2, True, False),
        ),  # fmt: skip
    ],
)
def test_resume_table(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    prior: dict[str, Any] | None,
    run: list[str] | None,
    force: bool,
    resuming: bool,
    expected: tuple[str, int, bool, bool],
) -> None:
    monkeypatch.setattr(convert, "generation_resumes_forced_run", lambda ctx: True)
    if run is not None:
        lake_run(tmp_path, "U-1", *run)
    decision = build.Decision("rebuild" if force else "incremental", "x")
    got = convert.plan_build(fake_ctx(prior), decision, tmp_path, resuming=resuming)
    assert (got.run_id, got.attempt, got.force, got.closed) == expected


@pytest.mark.parametrize(
    ("prior", "expected"),
    [
        # reconstrução interrompida, analytics sem a capacidade: recomeça do zero
        (
            {"build_run_id": "U-1", "build_tentativa": 1, "build_force": True},
            ("U-2", 2, True, False),
        ),
        (
            {"build_run_id": "U-2", "build_tentativa": 2, "build_force": True},
            ("U-3", 3, True, False),
        ),
    ],
)
def test_resume_table_without_the_analytics_capability(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    prior: dict[str, Any],
    expected: tuple[str, int, bool, bool],
) -> None:
    monkeypatch.setattr(convert, "generation_resumes_forced_run", lambda ctx: False)
    lake_run(tmp_path, prior["build_run_id"], "run_start", "task")
    got = convert.plan_build(
        fake_ctx(prior), build.Decision("incremental", "x"), tmp_path, resuming=True
    )
    assert (got.run_id, got.attempt, got.force, got.closed) == expected


def test_the_capability_is_only_asked_for_an_interrupted_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[int] = []

    def probe(ctx: Any) -> bool:
        asked.append(1)
        return True

    monkeypatch.setattr(convert, "generation_resumes_forced_run", probe)
    decision = build.Decision("incremental", "x")
    lake_run(tmp_path, "U-1", "run_start", "task")
    prior = {"build_run_id": "U-1", "build_tentativa": 1}
    convert.plan_build(fake_ctx(prior), decision, tmp_path, resuming=True)
    assert asked == []  # incremental interrompido: nem pergunta
    prior["build_force"] = True
    convert.plan_build(fake_ctx(prior), decision, tmp_path, resuming=True)
    assert asked == [1]


def _fake_generation(python: Path) -> Any:
    return SimpleNamespace(executable=lambda name: str(python), env=lambda: {})


def _fake_python(tmp_path: Path, name: str, module_body: str) -> Path:
    """Um "Python da geração": enxerga um ``quantilica.analytics.lake_build`` falso."""
    root = tmp_path / f"{name}-site"
    pkg = root / "quantilica" / "analytics"
    pkg.mkdir(parents=True)
    (root / "quantilica" / "__init__.py").write_text("")
    (pkg / "__init__.py").write_text("")
    (pkg / "lake_build.py").write_text(module_body)
    launcher = tmp_path / f"{name}-python"
    launcher.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        f"sys.path.insert(0, {str(root)!r})\n"
        "exec(sys.argv[sys.argv.index('-c') + 1])\n"
    )
    launcher.chmod(0o755)
    return launcher


def test_the_probe_reads_the_capability_from_the_generation_python(
    tmp_path: Path,
) -> None:
    modern = _fake_python(tmp_path, "novo", "RESUMES_FORCED_RUN = True\n")
    legacy = _fake_python(tmp_path, "antigo", "BUILD_DIRNAME = '.build'\n")
    assert convert.generation_resumes_forced_run(_fake_generation(modern))
    assert not convert.generation_resumes_forced_run(_fake_generation(legacy))
    missing = _fake_generation(tmp_path / "nao-existe")
    assert not convert.generation_resumes_forced_run(missing)


def test_run_is_complete_reads_the_last_line_only(tmp_path: Path) -> None:
    assert not convert.run_is_complete(tmp_path, "x")
    lake_run(tmp_path, "x", "run_complete", "task")
    assert not convert.run_is_complete(tmp_path, "x")
    lake_run(tmp_path, "x", "task", "run_complete")
    assert convert.run_is_complete(tmp_path, "x")
    (tmp_path / ".build" / "x.jsonl").write_text("{quebrado", encoding="utf-8")
    assert not convert.run_is_complete(tmp_path, "x")


def interrupt(ctx: RoundContext, request: build.BuildInput) -> BuildResult:
    ctx.signal_number = int(signal.SIGTERM)
    ctx.interrupted.set()
    return failed(BuildStatus.INTERRUPTED, 143)


def test_an_interrupted_incremental_build_resumes_with_the_same_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    script = Script(monkeypatch, interrupt, None)
    assert w.world.run() == 143
    kept = w.world.active()
    assert kept is not None and kept["estado"] == "interrompida"
    data = kept["etapas"]["conversao"]["dados"]
    assert data["build_run_id"] == f"{kept['run_uid']}-1"
    assert data["build_force"] is False and data["build_concluido"] is False
    assert w.world.run() == 0
    first, second = script.requests
    assert second.build_run_id == first.build_run_id
    assert not second.force
    assert w.last_summary()["retomada"] is True
    assert w.world.active() is None


def test_an_interrupted_rebuild_resumes_the_same_run_with_force(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(convert, "generation_resumes_forced_run", lambda ctx: True)
    w = new_world(tmp_path)
    script = Script(monkeypatch, None)
    assert w.world.run() == 0
    script.results = [interrupt, None]
    assert w.world.run(RunOptions(reconstruir=True)) == 143
    uid = w.world.active()["run_uid"]  # type: ignore[index]
    folders = w.world.folders
    # a autorização gravada sobrevive à interrupção...
    assert build.load_rebuild_request(folders, SOURCE) is not None
    # ...a rodada seguinte já não traz --reconstruir: o pedido gravado basta
    assert w.world.run() == 0
    _, first, second = script.requests
    assert first.build_run_id == f"{uid}-1" and first.force
    assert second.build_run_id == first.build_run_id and second.force


def test_an_interrupted_rebuild_starts_over_without_the_analytics_capability(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(convert, "generation_resumes_forced_run", lambda ctx: False)
    w = new_world(tmp_path)
    script = Script(monkeypatch, None)
    assert w.world.run() == 0
    script.results = [interrupt, None]
    assert w.world.run(RunOptions(reconstruir=True)) == 143
    uid = w.world.active()["run_uid"]  # type: ignore[index]
    assert build.load_rebuild_request(w.world.folders, SOURCE) is not None
    assert w.world.run() == 0
    _, first, second = script.requests
    assert first.build_run_id == f"{uid}-1" and first.force
    assert second.build_run_id == f"{uid}-2" and second.force


def test_a_finished_build_goes_straight_to_the_audit_on_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    done = failed(BuildStatus.INTERRUPTED, 143, build_done=True)

    def closed_then_interrupted(
        ctx: RoundContext, request: build.BuildInput
    ) -> BuildResult:
        interrupt(ctx, request)
        return done

    script = Script(monkeypatch, closed_then_interrupted, None)
    assert w.world.run() == 143
    data = w.world.active()["etapas"]["conversao"]["dados"]  # type: ignore[index]
    assert data["build_concluido"] is True
    assert w.world.run() == 0
    first, second = script.requests
    assert second.build_run_id == first.build_run_id


# --- fim da etapa em estado gravado ------------------------------------------------


def test_the_stage_state_is_saved_before_the_child_starts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    saved: list[dict[str, Any]] = []

    def probe(ctx: RoundContext, request: build.BuildInput) -> BuildResult:
        saved.append(w.world.active()["etapas"]["conversao"]["dados"])  # type: ignore[index]
        write_state(ctx, request)
        return approved()

    Script(monkeypatch, probe)
    assert w.world.run() == 0
    (data,) = saved
    assert data["build_run_id"].endswith("-1")
    assert data["build_tentativa"] == 1
    assert data["build_concluido"] is False
    assert data["auditoria_ok"] is False


# --- com o ledger de verdade -------------------------------------------------------


def test_the_embedded_ledger_accepts_the_run_and_the_lease(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from support.convert_world import make_world_for_real_ledger

    from quantilica.runner.ledgerapi import EmbeddedLedgerAccess

    w = make_world_for_real_ledger(tmp_path)
    script = Script(monkeypatch, None)
    assert w.run() == 0
    assert len(script.requests) == 1
    with EmbeddedLedgerAccess.open(w.cfg, w.folders) as ledger:
        # a concessão foi solta: outro dono (o mesmo host, neste caso) a toma de novo
        lease = ledger.acquire_lease("lake:build:rtn", ttl_seconds=60)
        assert lease.holder == w.cfg.host.id
        assert ledger.release_lease("lake:build:rtn")


# --- filho de verdade ---------------------------------------------------------------

lake = pytest.mark.lake


def signal_when_started(marker: Path, number: int) -> threading.Thread:
    def wait_then_signal() -> None:
        end = time.monotonic() + PATIENCE
        while time.monotonic() < end and not marker.exists():
            time.sleep(0.05)
        os.kill(os.getpid(), number)

    thread = threading.Thread(target=wait_then_signal, daemon=True)
    thread.start()
    return thread


@lake
def test_a_real_round_builds_audits_and_records_the_state(tmp_path: Path) -> None:
    pytest.importorskip("quantilica.analytics")
    w = new_world(tmp_path, files=("a.csv", "b.csv"))
    w.set_contracts(2)
    assert w.world.run() == 0
    assert w.parquets() == ["a.parquet", "b.parquet"]
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None
    assert recorded.snapshot.conversor == 2
    assert recorded.conversor == {"distribuicao": "rtn-fetcher", "versao": "0.7.6"}
    assert recorded.auditoria["resultado"] == "publicado"
    summary = w.last_summary()
    assert summary["build"]["decisao"] == "incremental"
    assert w.ledger.leases == {} and w.ledger.released == ["lake:build:rtn"]
    assert w.world.active() is None
    assert not build.before_path(w.world.folders, SOURCE).exists()
    calls = len(w.calls())
    # a rodada seguinte não tem o que converter
    assert w.world.run() == 0
    assert len(w.calls()) == calls
    assert w.last_summary()["etapas"]["conversao"]["motivo"] == "sem_mudanca"


@lake
def test_an_item_verified_later_is_converted_in_the_next_round(
    tmp_path: Path,
) -> None:
    pytest.importorskip("quantilica.analytics")
    w = new_world(tmp_path, files=("a.csv",))
    w.add("b.csv", verified=False)
    assert w.world.run() == 0
    assert w.parquets() == ["a.parquet"]
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.pendentes == 1
    assert w.last_summary()["visao"]["pendentes"] == 1
    w.verify("b.csv")
    assert w.world.run() == 0
    assert w.parquets() == ["a.parquet", "b.parquet"]
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.pendentes == 0
    assert w.last_summary()["visao"]["pendentes"] == 0


@lake
def test_the_build_timeout_exits_124(tmp_path: Path) -> None:
    pytest.importorskip("quantilica.analytics")
    w = new_world(tmp_path, limites={"timeout_build": "3s"})
    w.configure(behavior="slow", seconds=600)
    assert w.world.run() == 124
    assert w.last_summary()["resultado"] == "timeout"
    assert not w.world.folders.build_state(SOURCE).exists()
    assert w.ledger.leases == {}


@lake
def test_sigterm_during_the_build_exits_143_and_the_next_round_resumes(
    tmp_path: Path,
) -> None:
    pytest.importorskip("quantilica.analytics")
    w = new_world(tmp_path, install_signals=True)
    w.configure(behavior="slow", seconds=600)
    before = signal.getsignal(signal.SIGTERM)
    thread = signal_when_started(w.control / "started", signal.SIGTERM)
    assert w.world.run() == 143
    thread.join(timeout=PATIENCE)
    assert signal.getsignal(signal.SIGTERM) == before
    kept = w.world.active()
    assert kept is not None and kept["estado"] == "interrompida"
    data = kept["etapas"]["conversao"]["dados"]
    assert data["build_concluido"] is False
    run_id = data["build_run_id"]
    assert w.last_summary()["resultado"] == "interrompida"
    assert w.ledger.leases == {}

    w.configure()  # o conversor agora termina
    w.world.services.install_signals = False
    assert w.world.run() == 0
    summary = w.last_summary()
    assert summary["retomada"] is True
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.build_run_id == run_id
    assert w.parquets() == ["a.parquet"]


def plant_conversion(w: ConvertWorld, **dados: Any) -> str:
    """Deixa um ``ativa.json`` de uma conversão interrompida; devolve o ``run_uid``."""
    uid = "11111111-2222-3333-4444-555555555555"
    from support.round_world import GENERATION_ID

    folders = w.world.folders
    payload = {
        "versao": 1,
        "run_uid": uid,
        "fonte": SOURCE,
        "geracao": GENERATION_ID,
        "config_hash": state.config_hash(w.world.cfg, SOURCE),
        "papeis": ["converter"],
        "tentativa": 1,
        "retomada_de": None,
        "iniciada_em": state.utc_text(time.time() - 600),
        "pid": 999_999,
        "starttime": 1,
        "estado": "executando",
        "etapas": {"conversao": {"estado": "executando", "dados": dados}},
    }
    path = folders.active_round(SOURCE)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return uid


@lake
@pytest.mark.parametrize("report_kept", [True, False])
def test_a_closed_run_goes_to_the_audit_without_converting_again(
    tmp_path: Path, report_kept: bool
) -> None:
    pytest.importorskip("quantilica.analytics")
    w = new_world(tmp_path)
    assert w.world.run() == 0
    run_id = build.load_build_state(w.world.folders, SOURCE).build_run_id  # type: ignore[union-attr]
    converted = len(w.calls())
    # a queda veio depois do fechamento do run: o estado do build não foi gravado
    w.world.folders.build_state(SOURCE).unlink()
    if not report_kept:
        build.summary_path(w.world.folders, SOURCE, run_id).unlink()
    plant_conversion(
        w,
        build_run_id=run_id,
        build_tentativa=1,
        build_force=False,
        build_concluido=report_kept,
        auditoria_ok=False,
    )
    assert w.world.run() == 0
    assert len(w.calls()) == converted  # o conversor não foi chamado outra vez
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.build_run_id == run_id
    assert w.last_summary()["retomada"] is True


@lake
def test_the_run_is_complete_reader_agrees_with_the_real_lake_build(
    tmp_path: Path,
) -> None:
    pytest.importorskip("quantilica.analytics")
    from quantilica.analytics.lake_build import BUILD_DIRNAME, EVENT_RUN_COMPLETE

    from quantilica.runner import build_child

    assert convert.RUN_DIRNAME == BUILD_DIRNAME
    assert convert.RUN_COMPLETE_EVENT == EVENT_RUN_COMPLETE
    w = new_world(tmp_path)
    assert w.world.run() == 0
    folders = w.world.folders
    run_id = build.load_build_state(folders, SOURCE).build_run_id  # type: ignore[union-attr]
    assert convert.run_is_complete(folders.lake, run_id)
    assert build_child.run_is_complete(folders.lake, run_id)
    assert not convert.run_is_complete(folders.lake, "inexistente")
