"""Reconstrução: pedido, confirmação por contrato e autorização que sobrevive à rodada."""

from __future__ import annotations

import json
import os
import signal
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from support.convert_world import SOURCE, ConvertWorld, make_convert_world

from quantilica.runner import build
from quantilica.runner.build import BuildInput, BuildResult, BuildStatus, RebuildRequest
from quantilica.runner.run import RunOptions
from quantilica.runner.run import stages_convert as convert
from quantilica.runner.run.context import RoundContext

PATIENCE = 90.0
APPROVED = BuildResult(
    BuildStatus.APPROVED,
    0,
    "auditoria aprovada",
    True,
    True,
    {},
    {"ok": True, "publicacao": {SOURCE: {"resultado": "publicado"}}},
)


def new_world(tmp_path: Path, **kw: Any) -> ConvertWorld:
    w = make_convert_world(tmp_path, **kw)
    w.add("a.csv")
    w.add("b.csv")
    return w


def request_file(w: ConvertWorld) -> dict[str, Any] | None:
    path = w.world.folders.rebuild_request(SOURCE)
    if not path.exists():
        return None
    found: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return found


class Recorder:
    """Troca ``build.run_build`` por uma aprovação que grava o que recebeu."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.requests: list[BuildInput] = []
        monkeypatch.setattr(build, "run_build", self)

    def __call__(self, ctx: RoundContext, request: BuildInput, **_: Any) -> BuildResult:
        self.requests.append(request)
        recorded = build.BuildState(
            assinatura=request.view.signature,
            pendentes=request.view.pending,
            snapshot=request.snapshot,
            build_run_id=request.build_run_id,
        )
        build.write_json_atomic(ctx.folders.build_state(SOURCE), recorded.to_json())
        return APPROVED


def signal_when_started(marker: Path, number: int) -> threading.Thread:
    def wait_then_signal() -> None:
        end = time.monotonic() + PATIENCE
        while time.monotonic() < end and not marker.exists():
            time.sleep(0.05)
        os.kill(os.getpid(), number)

    thread = threading.Thread(target=wait_then_signal, daemon=True)
    thread.start()
    return thread


# --- confirmação por mudança de contrato --------------------------------------------


def test_a_contract_change_waits_for_confirmation_with_exit_20(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    recorder = Recorder(monkeypatch)
    w.set_contracts(1)
    assert w.world.run() == 0
    w.set_contracts(2)
    assert w.world.run() == 20
    assert len(recorder.requests) == 1  # a segunda rodada não converteu
    summary = w.last_summary()
    assert summary["resultado"] == "pendente_confirmacao"
    assert summary["exit_code"] == 20
    assert summary["build"]["decisao"] == "rebuild_pending"
    found = request_file(w)
    assert found is not None
    assert found["origem"] == "contrato" and found["autorizada"] is False
    assert found["contrato_antes"]["conversor"] == 1
    assert found["contrato_depois"]["conversor"] == 2
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.snapshot.conversor == 1
    assert w.world.active() is None


def test_the_confirmation_flag_turns_the_pending_rebuild_into_a_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    recorder = Recorder(monkeypatch)
    w.set_contracts(1)
    assert w.world.run() == 0
    w.set_contracts(2)
    assert w.world.run(RunOptions(confirmar_reconstrucao=True)) == 0
    assert [r.force for r in recorder.requests] == [False, True]
    assert w.last_summary()["build"]["decisao"] == "rebuild"


def test_a_stored_authorization_for_the_pair_rebuilds_without_the_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    recorder = Recorder(monkeypatch)
    w.set_contracts(1)
    assert w.world.run() == 0
    w.set_contracts(2)
    pair = ("contrato", {"conversor": 1, "datasets": {"ds1": 1}})
    build.write_rebuild_request(
        w.world.folders,
        SOURCE,
        RebuildRequest(
            "2026-12-26T00:00:00Z",
            pair[0],
            pair[1],
            {"conversor": 2, "datasets": {"ds1": 1}},
            True,
        ),  # fmt: skip
    )
    assert w.world.run() == 0
    assert recorder.requests[-1].force


def test_an_authorization_for_another_pair_does_not_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    recorder = Recorder(monkeypatch)
    w.set_contracts(1)
    assert w.world.run() == 0
    w.set_contracts(3)  # o contrato mudou de novo depois da confirmação
    build.write_rebuild_request(
        w.world.folders,
        SOURCE,
        RebuildRequest(
            "2026-12-26T00:00:00Z",
            "contrato",
            {"conversor": 1, "datasets": {"ds1": 1}},
            {"conversor": 2, "datasets": {"ds1": 1}},
            True,
        ),  # fmt: skip
    )
    assert w.world.run() == 20
    assert len(recorder.requests) == 1
    found = request_file(w)
    assert found is not None and found["autorizada"] is False
    assert found["contrato_depois"]["conversor"] == 3


def test_a_layout_change_also_waits_for_confirmation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    Recorder(monkeypatch)
    assert w.world.run() == 0
    layout, schema = convert.lake_versions()
    monkeypatch.setattr(convert, "lake_versions", lambda: (layout + 1, schema))
    assert w.world.run() == 20
    assert w.last_summary()["resultado"] == "pendente_confirmacao"


# --- pedido explícito ---------------------------------------------------------------


def test_an_explicit_request_is_authorized_and_survives_a_failed_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = new_world(tmp_path)
    forced: list[bool] = []

    def timeout(ctx: RoundContext, request: BuildInput, **_: Any) -> BuildResult:
        forced.append(request.force)
        return BuildResult(BuildStatus.TIMEOUT, 124, "tempo limite", False, False)

    monkeypatch.setattr(build, "run_build", timeout)
    assert w.world.run(RunOptions(reconstruir=True)) == 124
    found = request_file(w)
    assert found is not None
    assert found["origem"] == "pedido" and found["autorizada"] is True
    # a rodada seguinte não traz a opção, mas o pedido gravado ainda vale
    assert w.world.run() == 124
    assert forced == [True, True]


# --- com o filho de verdade ---------------------------------------------------------


@pytest.mark.lake
def test_a_confirmed_rebuild_forces_the_converter_and_clears_the_request(
    tmp_path: Path,
) -> None:
    pytest.importorskip("quantilica.analytics")
    w = new_world(tmp_path)
    w.set_contracts(1)
    assert w.world.run() == 0
    assert [c["force"] for c in w.calls()] == [False]
    w.set_contracts(2)
    assert w.world.run() == 20
    assert request_file(w) is not None
    assert len(w.calls()) == 1
    assert w.world.run(RunOptions(confirmar_reconstrucao=True)) == 0
    assert [c["force"] for c in w.calls()] == [False, True]
    assert request_file(w) is None  # só sai depois da auditoria aprovada
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.snapshot.conversor == 2
    assert w.world.run() == 0  # o contrato novo já é o gravado
    assert len(w.calls()) == 2


@pytest.mark.lake
def test_a_timed_out_rebuild_keeps_the_request_for_the_next_round(
    tmp_path: Path,
) -> None:
    pytest.importorskip("quantilica.analytics")
    w = new_world(tmp_path, limites={"timeout_build": "3s"})
    assert w.world.run() == 0
    w.configure(behavior="slow", seconds=600)
    assert w.world.run(RunOptions(reconstruir=True)) == 124
    found = request_file(w)
    assert found is not None and found["autorizada"] is True
    w.configure()
    assert w.world.run() == 0  # sem --reconstruir: o pedido gravado reconstrói
    assert [c["force"] for c in w.calls()][-1] is True
    assert request_file(w) is None


@pytest.mark.lake
def test_an_interrupted_rebuild_starts_over_with_a_new_run_id(tmp_path: Path) -> None:
    pytest.importorskip("quantilica.analytics")
    w = new_world(tmp_path, install_signals=True)
    assert w.world.run() == 0
    first_calls = len(w.calls())
    w.configure(behavior="slow", seconds=600)
    thread = signal_when_started(w.control / "started", signal.SIGTERM)
    assert w.world.run(RunOptions(reconstruir=True)) == 143
    thread.join(timeout=PATIENCE)
    kept = w.world.active()
    assert kept is not None
    data = kept["etapas"]["conversao"]["dados"]
    assert data["build_force"] is True
    uid = kept["run_uid"]
    assert data["build_run_id"] == f"{uid}-1"
    assert request_file(w) is not None

    w.configure()
    w.world.services.install_signals = False
    assert w.world.run() == 0
    recorded = build.load_build_state(w.world.folders, SOURCE)
    assert recorded is not None and recorded.build_run_id == f"{uid}-2"
    assert [c["force"] for c in w.calls()][first_calls:][-1] is True
    assert request_file(w) is None
