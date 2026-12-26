"""Sobreposição entre rodadas da mesma fonte e rodada encerrada por sinal."""

from __future__ import annotations

import json
import os
import select
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from support.fake_collection import FakeCollection
from support.round_world import World, make_world

from quantilica.runner.paths import Folders
from quantilica.runner.run.context import RoundContext, StageResult

PATIENCE = 60.0

_HOLDER = """
import json, sys, time
from pathlib import Path
from quantilica.runner.paths import Folders
from quantilica.runner.locks import SourceLock
base = Path(sys.argv[1])
f = Folders(pasta=base, bruto=base / "bruto", trabalho=base / "trabalho",
            lake=base / "lake", ledger=base / "ledger", travas=base / "travas",
            estado=base / "estado", geracoes=base / "geracoes")
held = SourceLock(f, "rtn", command="dono").acquire()
print("pronto", flush=True)
time.sleep(600)
"""


@pytest.fixture
def holder(tmp_path: Path) -> Iterator[subprocess.Popen[str]]:
    """Um processo criado aqui que segura a trava da fonte."""
    base = tmp_path / "dados"
    base.mkdir(parents=True, exist_ok=True)
    child = subprocess.Popen(
        [sys.executable, "-c", _HOLDER, str(base)],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        ready, _, _ = select.select([child.stdout], [], [], PATIENCE)
        assert ready and child.stdout.readline().strip() == "pronto"
        yield child
    finally:
        child.kill()
        child.wait(timeout=PATIENCE)


def test_second_round_is_skipped_and_leaves_the_owner_alone(
    tmp_path: Path, holder: subprocess.Popen[str]
) -> None:
    fake = FakeCollection()
    w = make_world(tmp_path, collection=fake)
    meta_before = w.folders.source_meta("rtn").read_text(encoding="utf-8")
    assert w.run() == 0
    summary = w.last_summary()
    assert summary["resultado"] == "pulada"
    assert summary["etapas"]["trava"]["motivo"] == "sobreposicao"
    assert fake.calls == []
    assert w.folders.source_meta("rtn").read_text(encoding="utf-8") == meta_before
    assert json.loads(meta_before)["pid"] == holder.pid
    assert w.active() is None
    assert not w.folders.last_end("rtn").exists()


def test_conversion_round_creates_nothing_while_the_source_is_locked(
    tmp_path: Path, holder: subprocess.Popen[str]
) -> None:
    called: list[str] = []

    def convert(ctx: RoundContext) -> StageResult:
        called.append("conversao")
        return StageResult(0)

    w = make_world(
        tmp_path, collection=None, roles=("converter",), stages={"conversao": convert}
    )
    assert w.run() == 0
    assert called == []
    assert not any(w.folders.view("rtn").iterdir())
    assert not any(w.folders.scratch("rtn").iterdir())


def test_a_round_does_not_hold_the_lock_after_it_ends(tmp_path: Path) -> None:
    w = make_world(tmp_path, collection=FakeCollection())
    assert w.run() == 0
    assert w.run() == 0  # a segunda também executa: nada ficou preso
    assert [s["resultado"] for s in w.summaries()] == ["ok", "ok"]


def test_fila_timeout_exits_75_with_pulada_fila(tmp_path: Path) -> None:
    folders = Folders.from_config(make_world(tmp_path).cfg)
    from quantilica.runner.pools import HeldSlot, PoolSlots

    held = PoolSlots(folders, "network-light", 2, 0.0).acquire()
    assert isinstance(held, HeldSlot)
    held2 = PoolSlots(folders, "network-light", 2, 0.0).acquire()
    assert isinstance(held2, HeldSlot)
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    try:
        w = make_world(
            tmp_path,
            collection=FakeCollection(),
            limites={"espera": {"network-light": "1h"}},
            monotonic=lambda: now[0],
            sleep=sleep,
        )
        assert w.run() == 75
        summary = w.last_summary()
        assert summary["resultado"] == "pulada"
        assert summary["etapas"]["trava"]["motivo"] == "fila"
        assert w.active() is None
    finally:
        held.release()
        held2.release()


# --- sinais ---------------------------------------------------------------------

_SLEEPER = "import sys, time; open(sys.argv[1], 'w').write('no ar'); time.sleep(600)"


def _send_when_running(marker: Path, number: int) -> threading.Thread:
    """Espera o filho do teste gravar o marcador e então sinaliza o próprio processo."""

    def wait_then_signal() -> None:
        end = time.monotonic() + PATIENCE
        while time.monotonic() < end and not marker.exists():
            time.sleep(0.05)
        os.kill(os.getpid(), number)

    thread = threading.Thread(target=wait_then_signal, daemon=True)
    thread.start()
    return thread


def _signalled_world(tmp_path: Path, marker: Path) -> World:
    def coleta(ctx: RoundContext) -> StageResult:
        outcome = ctx.run_step(
            [sys.executable, "-c", _SLEEPER, str(marker)],
            name="longo",
            grace_seconds=5,
        )
        return StageResult(outcome.exit_code, signal=outcome.signal, stop=True)

    return make_world(
        tmp_path,
        collection=FakeCollection(),
        stages={"coleta": coleta},
        install_signals=True,
    )


@pytest.mark.parametrize(
    ("number", "code"),
    [(signal.SIGTERM, 143), (signal.SIGINT, 130), (signal.SIGHUP, 129)],
)
def test_signal_stops_the_step_and_marks_the_round_interrupted(
    tmp_path: Path, number: signal.Signals, code: int
) -> None:
    marker = tmp_path / "no-ar"
    w = _signalled_world(tmp_path, marker)
    before = signal.getsignal(number)
    thread = _send_when_running(marker, number)
    assert w.run() == code
    thread.join(timeout=PATIENCE)
    assert signal.getsignal(number) == before  # o tratador anterior volta
    summary = w.last_summary()
    assert summary["resultado"] == "interrompida"
    assert summary["exit_code"] == code
    assert summary["sinal"] == int(number)
    # o resumo roda, mas o estado fica para a próxima rodada retomar
    kept = w.active()
    assert kept is not None and kept["estado"] == "interrompida"
    assert kept["etapas"]["coleta"]["estado"] == "falhou"


def test_round_after_a_signal_resumes(tmp_path: Path) -> None:
    marker = tmp_path / "no-ar"
    w = _signalled_world(tmp_path, marker)
    thread = _send_when_running(marker, signal.SIGTERM)
    assert w.run() == 143
    thread.join(timeout=PATIENCE)
    uid = w.active()["run_uid"]  # type: ignore[index]

    fake = FakeCollection()
    again = make_world(tmp_path, collection=fake)
    assert again.run() == 0
    assert fake.calls == ["check", "plan", "sync", "register"]  # coleta refeita
    summary = again.last_summary()
    assert summary["retomada"] is True and summary["run_uid"] == uid
