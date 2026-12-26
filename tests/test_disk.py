"""Porta de largada e vigia do disco, com medida e relógio injetados.

Os testes com processo real só agem sobre processos que eles mesmos criaram, achados
pelo PID devolvido na criação.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from quantilica.runner.disk import (
    DiskLimits,
    DiskWatchdog,
    LaunchGate,
    Postpone,
    Proceed,
    apaga_local_error,
    free_bytes,
)
from quantilica.runner.proc import ActiveStep, Deadline, StepTracker, run_step

GB = 1_000_000_000
LIMITS = DiskLimits(
    aviso=12 * GB, pausa=6 * GB, retomada=18 * GB, intervalo=15.0, pausa_max=3600.0
)
PY = sys.executable


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakeDf:
    """Medida injetada: devolve a próxima da fila e repete a última."""

    def __init__(self, *values: int | None) -> None:
        self.values = list(values)
        self.calls = 0

    def __call__(self, path: Path) -> int | None:
        self.calls += 1
        if len(self.values) > 1:
            return self.values.pop(0)
        return self.values[0]


def state(pid: int) -> str | None:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("State:"):
                return line.split(":", 1)[1].strip()[:1]
    except OSError:
        return None
    return None


def wait_for(predicate, timeout: float = 20.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def kill_quietly(*pids: int) -> None:
    for pid in pids:
        try:
            os.kill(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass


# ---------------------------------------------------------------- função pura


def test_apaga_local_requires_streaming_collection() -> None:
    assert apaga_local_error(True, False) is not None
    assert "apaga_local" in (apaga_local_error(True, False) or "")
    assert apaga_local_error(True, True) is None
    assert apaga_local_error(False, False) is None
    assert apaga_local_error(False, True) is None


def test_free_bytes_measures_and_tolerates_missing(tmp_path: Path) -> None:
    assert (free_bytes(tmp_path) or 0) > 0
    assert free_bytes(tmp_path / "nao" / "existe") is None


# ---------------------------------------------------------------- LaunchGate


def test_gate_proceeds_without_raw_folder_or_without_measure(tmp_path: Path) -> None:
    gate = LaunchGate(LIMITS, free_fn=FakeDf(1))
    assert gate.check(tmp_path / "ausente") == Proceed()
    gate = LaunchGate(LIMITS, free_fn=FakeDf(None))
    assert gate.check(tmp_path) == Proceed()


def test_gate_proceeds_with_plenty_of_space(tmp_path: Path) -> None:
    gate = LaunchGate(LIMITS, free_fn=FakeDf(50 * GB))
    result = gate.check(tmp_path)
    assert result == Proceed(free=50 * GB, warning=None)


def test_gate_warns_between_pause_and_warning(tmp_path: Path) -> None:
    gate = LaunchGate(LIMITS, free_fn=FakeDf(8 * GB))
    result = gate.check(tmp_path)
    assert isinstance(result, Proceed)
    assert result.warning is not None
    assert result.warning.startswith("[Aviso]")


def test_gate_postpones_below_pause_without_apaga_local(tmp_path: Path) -> None:
    df = FakeDf(5 * GB)
    clock = FakeClock()
    gate = LaunchGate(LIMITS, free_fn=df, clock=clock, sleep=clock.sleep)
    result = gate.check(tmp_path)
    assert isinstance(result, Postpone)
    assert result.free == 5 * GB
    assert result.pausa == 6 * GB
    assert clock.now == 0  # não espera
    assert df.calls == 1


def test_gate_with_apaga_local_waits_until_resume(tmp_path: Path) -> None:
    df = FakeDf(5 * GB, 7 * GB, 17 * GB, 19 * GB)
    clock = FakeClock()
    deadline = Deadline(100, clock)
    gate = LaunchGate(
        LIMITS, apaga_local=True, free_fn=df, clock=clock, sleep=clock.sleep
    )
    result = gate.check(tmp_path, deadline=deadline)
    assert result == Proceed(free=19 * GB)
    assert clock.now == 45  # três passos de 15 s
    assert deadline.restante() == 100  # a espera não gastou o prazo
    assert not deadline.paused


def test_gate_with_apaga_local_gives_up_at_max_pause(tmp_path: Path) -> None:
    clock = FakeClock()
    limits = DiskLimits(pausa_max=60.0)
    gate = LaunchGate(
        limits, apaga_local=True, free_fn=FakeDf(1 * GB), clock=clock, sleep=clock.sleep
    )
    result = gate.check(tmp_path)
    assert isinstance(result, Postpone)
    assert result.waited >= 60
    assert clock.now == 60


def test_gate_wait_stops_on_signal(tmp_path: Path) -> None:
    clock = FakeClock()
    event = threading.Event()
    event.set()
    gate = LaunchGate(
        LIMITS, apaga_local=True, free_fn=FakeDf(1 * GB), clock=clock, sleep=clock.sleep
    )
    assert isinstance(gate.check(tmp_path, interrupted=event), Postpone)


# ------------------------------------------------------------- DiskWatchdog


def make_watchdog(
    tmp_path: Path, tracker: StepTracker, df: FakeDf, clock: FakeClock, kills: list
) -> DiskWatchdog:
    return DiskWatchdog(
        tmp_path,
        tracker,
        LIMITS,
        free_fn=df,
        clock=clock,
        kill=lambda pid, sig: kills.append((pid, sig)),
        list_descendants=lambda pid: [pid * 10, pid * 10 + 1],
    )


def test_watchdog_does_nothing_with_space(tmp_path: Path) -> None:
    tracker = StepTracker()
    tracker.add(ActiveStep(5, "a", True))
    kills: list = []
    wd = make_watchdog(tmp_path, tracker, FakeDf(30 * GB), FakeClock(), kills)
    wd.tick()
    assert kills == []
    assert not wd.frozen


def test_watchdog_freezes_tree_resends_and_resumes(tmp_path: Path) -> None:
    clock = FakeClock()
    deadline = Deadline(100, clock)
    tracker = StepTracker()
    tracker.add(ActiveStep(5, "coleta", True, deadline))
    kills: list = []
    df = FakeDf(10 * GB, 10 * GB, 20 * GB)
    wd = make_watchdog(tmp_path, tracker, df, clock, kills)
    wd.tick()
    assert wd.frozen
    assert deadline.paused
    assert set(kills) == {
        (5, signal.SIGSTOP),
        (50, signal.SIGSTOP),
        (51, signal.SIGSTOP),
    }
    kills.clear()
    clock.now += 15
    wd.tick()  # ainda abaixo da retomada: reenvia para pegar processos novos
    assert {sig for _, sig in kills} == {signal.SIGSTOP}
    kills.clear()
    clock.now += 15
    wd.tick()
    assert not wd.frozen
    assert not deadline.paused
    assert {sig for _, sig in kills} == {signal.SIGCONT}
    assert {pid for pid, _ in kills} == {5, 50, 51}
    assert deadline.restante() == 100  # os 30 s de pausa não contaram


def test_watchdog_leaves_non_pausable_steps_alone(tmp_path: Path) -> None:
    tracker = StepTracker()
    tracker.add(ActiveStep(7, "stream", False))
    tracker.add(ActiveStep(8, "fetcher", True))
    kills: list = []
    wd = make_watchdog(tmp_path, tracker, FakeDf(1 * GB), FakeClock(), kills)
    wd.tick()
    assert {pid for pid, _ in kills} == {8, 80, 81}


def test_watchdog_aborts_after_max_pause(tmp_path: Path) -> None:
    clock = FakeClock()
    tracker = StepTracker()
    tracker.add(ActiveStep(5, "coleta", True, Deadline(100, clock)))
    kills: list = []
    limits = DiskLimits(pausa_max=120.0)
    abort = threading.Event()
    wd = DiskWatchdog(
        tmp_path,
        tracker,
        limits,
        abort=abort,
        free_fn=FakeDf(1 * GB),
        clock=clock,
        kill=lambda pid, sig: kills.append((pid, sig)),
        list_descendants=lambda pid: [],
    )
    wd.tick()
    assert wd.frozen
    assert not abort.is_set()
    clock.now += 119
    wd.tick()
    assert not abort.is_set()
    clock.now += 2
    wd.tick()
    assert abort.is_set()
    assert wd.aborted_by_disk
    assert not wd.frozen
    assert (5, signal.SIGCONT) in kills


def test_watchdog_release_resumes_what_it_froze(tmp_path: Path) -> None:
    tracker = StepTracker()
    tracker.add(ActiveStep(5, "a", True))
    kills: list = []
    wd = make_watchdog(tmp_path, tracker, FakeDf(1 * GB), FakeClock(), kills)
    wd.tick()
    kills.clear()
    wd.release()
    assert {sig for _, sig in kills} == {signal.SIGCONT}
    assert not wd.frozen


def test_watchdog_without_measure_and_not_frozen_does_nothing(tmp_path: Path) -> None:
    tracker = StepTracker()
    tracker.add(ActiveStep(5, "a", True))
    kills: list = []
    wd = make_watchdog(tmp_path, tracker, FakeDf(None), FakeClock(), kills)
    wd.tick()
    assert kills == []
    assert wd.notes == []


def test_watchdog_resumes_when_the_measure_is_lost_while_frozen(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    deadline = Deadline(100, clock)
    tracker = StepTracker()
    tracker.add(ActiveStep(5, "coleta", True, deadline))
    kills: list = []
    abort = threading.Event()
    wd = DiskWatchdog(
        tmp_path,
        tracker,
        DiskLimits(pausa_max=60.0),
        abort=abort,
        free_fn=FakeDf(1 * GB, None),
        clock=clock,
        kill=lambda pid, sig: kills.append((pid, sig)),
        list_descendants=lambda pid: [],
    )
    wd.tick()
    assert wd.frozen and deadline.paused
    clock.now += 10_000  # muito além do pausa_max, mas já sem medida
    wd.tick()
    assert not wd.frozen
    assert not deadline.paused
    assert deadline.restante() == 100  # a pausa não gastou o prazo
    assert (5, signal.SIGCONT) in kills
    assert len(wd.notes) == 1 and "sem medida" in wd.notes[0]
    assert not abort.is_set()


# ----------------------------------------------------- SIGSTOP/SIGCONT reais


def test_watchdog_stops_and_continues_a_real_sleep(tmp_path: Path) -> None:
    child = subprocess.Popen(["sleep", "120"])
    try:
        tracker = StepTracker()
        tracker.add(ActiveStep(child.pid, "sleep", True))
        df = FakeDf(1 * GB, 30 * GB)
        wd = DiskWatchdog(tmp_path, tracker, LIMITS, free_fn=df)
        wd.tick()
        assert wait_for(lambda: state(child.pid) == "T")
        wd.tick()
        assert wait_for(lambda: state(child.pid) in ("S", "R"))
    finally:
        kill_quietly(child.pid)
        child.wait()


def test_watchdog_freezes_descendants_in_other_session(tmp_path: Path) -> None:
    pidfile = tmp_path / "pid"
    code = (
        "import subprocess, time\n"
        "c = subprocess.Popen(['sleep', '120'], start_new_session=True)\n"
        f"open({str(pidfile)!r}, 'w').write(str(c.pid))\n"
        "time.sleep(120)\n"
    )
    parent = subprocess.Popen([PY, "-c", code])
    other = 0
    try:
        assert wait_for(lambda: pidfile.exists() and pidfile.read_text() != "")
        other = int(pidfile.read_text())
        assert os.getsid(other) != os.getsid(parent.pid)
        tracker = StepTracker()
        tracker.add(ActiveStep(parent.pid, "coleta", True))
        df = FakeDf(1 * GB, 30 * GB)
        wd = DiskWatchdog(tmp_path, tracker, LIMITS, free_fn=df)
        wd.tick()
        assert wait_for(lambda: state(other) == "T")
        assert wait_for(lambda: state(parent.pid) == "T")
        wd.tick()
        assert wait_for(lambda: state(other) in ("S", "R"))
        assert wait_for(lambda: state(parent.pid) in ("S", "R"))
    finally:
        kill_quietly(other, parent.pid)
        parent.wait()


def test_non_pausable_real_step_is_not_frozen(tmp_path: Path) -> None:
    child = subprocess.Popen(["sleep", "120"])
    try:
        tracker = StepTracker()
        tracker.add(ActiveStep(child.pid, "stream", False))
        wd = DiskWatchdog(tmp_path, tracker, LIMITS, free_fn=FakeDf(1 * GB))
        wd.tick()
        time.sleep(0.3)
        assert state(child.pid) in ("S", "R")
    finally:
        kill_quietly(child.pid)
        child.wait()


def test_paused_step_does_not_spend_its_deadline_and_dies_when_aborted(
    tmp_path: Path,
) -> None:
    """Passo real congelado pelo vigia: o prazo não corre e o aborto o encerra."""
    tracker = StepTracker()
    clock = FakeClock()
    deadline = Deadline(3.0, clock)
    abort = threading.Event()
    df = FakeDf(1 * GB)
    wd = DiskWatchdog(
        tmp_path,
        tracker,
        DiskLimits(intervalo=1.0, pausa_max=60.0),
        abort=abort,
        free_fn=df,
    )
    result: list = []
    thread = threading.Thread(
        target=lambda: result.append(
            run_step(
                ["sleep", "120"],
                name="congelado",
                deadline=deadline,
                tracker=tracker,
                abort=abort,
                grace_seconds=20,
            )
        )
    )
    thread.start()
    try:
        assert wait_for(lambda: len(tracker.active()) == 1)
        wd.tick()
        assert wd.frozen
        pid = tracker.active()[0].pid
        assert wait_for(lambda: state(pid) == "T")
        clock.now += 1000  # passa do prazo de 3 s: pausado, não estoura
        time.sleep(0.5)
        assert thread.is_alive()
        assert not deadline.expired()
        abort.set()
        thread.join(timeout=60)
        assert not thread.is_alive()
        out = result[0]
        assert out.aborted
        assert not out.timed_out
        assert out.signal == signal.SIGTERM
    finally:
        wd.release()
        abort.set()
        thread.join(timeout=60)


def test_watchdog_thread_starts_and_stop_resumes(tmp_path: Path) -> None:
    child = subprocess.Popen(["sleep", "120"])
    try:
        tracker = StepTracker()
        tracker.add(ActiveStep(child.pid, "sleep", True))
        wd = DiskWatchdog(
            tmp_path,
            tracker,
            DiskLimits(intervalo=1.0),
            free_fn=FakeDf(1 * GB),
        )
        wd.start()
        assert wait_for(lambda: state(child.pid) == "T")
        wd.stop()
        assert wait_for(lambda: state(child.pid) in ("S", "R"))
    finally:
        kill_quietly(child.pid)
        child.wait()


def test_watchdog_aborts_when_intermittent_pauses_spend_the_quota(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    tracker = StepTracker()
    tracker.add(ActiveStep(5, "coleta", True, Deadline(1000, clock)))
    abort = threading.Event()
    wd = DiskWatchdog(
        tmp_path,
        tracker,
        DiskLimits(pausa_max=120.0),
        abort=abort,
        free_fn=FakeDf(1 * GB, 30 * GB, 1 * GB, 30 * GB, 1 * GB),
        clock=clock,
        kill=lambda pid, sig: None,
        list_descendants=lambda pid: [],
    )
    for _ in range(2):  # cada pausa gasta 100 s: nenhuma passa de 120 sozinha
        wd.tick()
        clock.now += 100
        wd.tick()  # o disco volta e a árvore é retomada
        assert not abort.is_set()
    wd.tick()  # a terceira pausa já começa com a cota gasta
    assert abort.is_set()
    assert wd.aborted_by_disk
