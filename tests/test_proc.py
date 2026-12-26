"""Prazo, passo em grupo próprio e árvore de descendentes.

Os processos reais são sempre criados pelo próprio teste e achados pelo PID que a
criação devolve; as margens de tempo são largas porque a máquina pode estar carregada.
"""

from __future__ import annotations

import os
import signal
import sys
import threading
import time
from pathlib import Path

import pytest

from quantilica.runner.proc import (
    Deadline,
    StepTracker,
    descendants,
    run_step,
    start_step,
    start_time,
)

PY = sys.executable


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    try:
        state = Path(f"/proc/{pid}/status").read_text()
    except OSError:
        return False
    return "State:\tZ" not in state


def wait_for(predicate, timeout: float = 20.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def read_pid(path: Path) -> int:
    assert wait_for(lambda: path.exists() and path.read_text().strip() != "")
    return int(path.read_text().strip())


def kill_quietly(*pids: int) -> None:
    for pid in pids:
        try:
            os.kill(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass


# ---------------------------------------------------------------- Deadline


def test_deadline_counts_down_with_the_clock() -> None:
    clock = FakeClock()
    deadline = Deadline(10, clock)
    assert deadline.restante() == 10
    clock.now += 4
    assert deadline.restante() == 6
    assert not deadline.expired()
    clock.now += 7
    assert deadline.restante() == 0
    assert deadline.expired()


def test_deadline_without_limit_never_expires() -> None:
    clock = FakeClock()
    deadline = Deadline(None, clock)
    clock.now += 10**9
    assert deadline.restante() is None
    assert not deadline.expired()


def test_deadline_discounts_paused_time() -> None:
    clock = FakeClock()
    deadline = Deadline(10, clock)
    clock.now += 6
    deadline.pausar()
    assert deadline.paused
    clock.now += 500
    assert deadline.restante() == 4
    assert not deadline.expired()
    deadline.retomar()
    assert not deadline.paused
    clock.now += 3
    assert deadline.restante() == 1
    clock.now += 2
    assert deadline.expired()


def test_deadline_pause_and_resume_are_idempotent() -> None:
    clock = FakeClock()
    deadline = Deadline(10, clock)
    deadline.retomar()
    deadline.pausar()
    clock.now += 5
    deadline.pausar()
    clock.now += 5
    deadline.retomar()
    deadline.retomar()
    clock.now += 2
    assert deadline.restante() == 8


# ------------------------------------------------------------- descendants


def test_descendants_from_synthetic_proc(tmp_path: Path) -> None:
    def stat(pid: int, comm: str, ppid: int) -> None:
        folder = tmp_path / str(pid)
        folder.mkdir()
        (folder / "stat").write_text(f"{pid} ({comm}) S {ppid} 1 1 0 -1\n")

    stat(10, "raiz", 1)
    stat(11, "filho (a) b", 10)
    stat(12, "filho", 10)
    stat(13, "neto", 11)
    stat(14, "outro", 99)
    (tmp_path / "self").mkdir()
    assert sorted(descendants(10, tmp_path)) == [11, 12, 13]
    assert descendants(14, tmp_path) == []
    assert descendants(10, tmp_path / "ausente") == []


def test_descendants_sees_child_in_another_session(tmp_path: Path) -> None:
    pidfile = tmp_path / "pid"
    code = (
        "import subprocess, sys, time\n"
        "c = subprocess.Popen(['sleep', '60'], start_new_session=True)\n"
        f"open({str(pidfile)!r}, 'w').write(str(c.pid))\n"
        "time.sleep(60)\n"
    )
    import subprocess

    parent = subprocess.Popen([PY, "-c", code])
    child = 0
    try:
        child = read_pid(pidfile)
        assert child in descendants(parent.pid)
        assert os.getpgid(child) != os.getpgid(parent.pid)
        assert parent.pid not in descendants(parent.pid)
    finally:
        kill_quietly(child, parent.pid)
        parent.wait()


# ---------------------------------------------------------------- run_step


def test_run_step_success_logs_and_measures(tmp_path: Path) -> None:
    log = tmp_path / "logs" / "passo.log"
    out = run_step(
        [
            PY,
            "-c",
            "x = bytearray(60 * 1024 * 1024); print('ola'); raise SystemExit(0)",
        ],
        name="ok",
        log_path=log,
    )
    assert out.exit_code == 0
    assert out.signal is None
    assert not out.timed_out
    assert out.log_path == log
    assert "ola" in log.read_text()
    assert out.peak_memory_mb > 20
    assert out.seconds >= 0


def test_run_step_reports_exit_code_and_signal(tmp_path: Path) -> None:
    out = run_step([PY, "-c", "raise SystemExit(3)"], name="tres")
    assert (out.exit_code, out.signal) == (3, None)
    kill_self = "import os, signal; os.kill(os.getpid(), signal.SIGKILL)"
    out = run_step([PY, "-c", kill_self], name="morto")
    assert (out.exit_code, out.signal) == (137, 9)


def test_run_step_env_extra_and_missing_program(tmp_path: Path) -> None:
    log = tmp_path / "e.log"
    out = run_step(
        [PY, "-c", "import os; print(os.environ['PASSO_X'])"],
        name="env",
        env={"PATH": os.environ["PATH"]},
        env_extra={"PASSO_X": "valor"},
        log_path=log,
    )
    assert out.exit_code == 0
    assert log.read_text().strip() == "valor"
    missing = run_step(["/nao/existe/programa"], name="sumiu")
    assert missing.exit_code == 127
    assert missing.error is not None


def test_run_step_runs_in_its_own_group(tmp_path: Path) -> None:
    log = tmp_path / "g.log"
    code = "import os; print(os.getpgrp() == os.getpid())"
    out = run_step([PY, "-c", code], name="grupo", log_path=log)
    assert out.exit_code == 0
    assert log.read_text().strip() == "True"


def test_run_step_deadline_gives_124_and_stops_the_group(tmp_path: Path) -> None:
    pidfile = tmp_path / "pid"
    code = (
        "import subprocess, time\n"
        "c = subprocess.Popen(['sleep', '60'])\n"
        f"open({str(pidfile)!r}, 'w').write(str(c.pid))\n"
        "c.wait()\n"
    )
    clock = FakeClock()
    result: list = []
    thread = threading.Thread(
        target=lambda: result.append(
            run_step(
                [PY, "-c", code],
                name="prazo",
                deadline=Deadline(1.5, clock),
                grace_seconds=20,
            )
        )
    )
    thread.start()
    child = read_pid(pidfile)
    try:
        clock.now += 100  # o prazo estoura só depois de o filho existir
        thread.join(timeout=60)
        assert not thread.is_alive()
        out = result[0]
        assert out.exit_code == 124
        assert out.timed_out
        assert wait_for(lambda: not alive(child))
    finally:
        kill_quietly(child)


def test_run_step_expired_deadline_does_not_start(tmp_path: Path) -> None:
    marker = tmp_path / "rodou"
    clock = FakeClock()
    deadline = Deadline(1, clock)
    clock.now += 5
    out = run_step(
        [PY, "-c", f"open({str(marker)!r}, 'w')"], name="nao", deadline=deadline
    )
    assert out.exit_code == 124
    assert out.pid is None
    assert not marker.exists()


def test_run_step_signal_mark_interrupts(tmp_path: Path) -> None:
    event = threading.Event()
    threading.Timer(0.6, event.set).start()
    started = time.monotonic()
    out = run_step(
        [PY, "-c", "import time; time.sleep(60)"],
        name="sinal",
        interrupted=event,
        grace_seconds=20,
    )
    assert out.interrupted
    assert out.signal == signal.SIGTERM
    assert out.exit_code == 143
    assert time.monotonic() - started < 40


def test_run_step_does_not_start_when_already_interrupted(tmp_path: Path) -> None:
    event = threading.Event()
    event.set()
    out = run_step([PY, "-c", "pass"], name="x", interrupted=event)
    assert out.interrupted
    assert out.exit_code == 130
    assert out.pid is None


def test_graceful_group_signals_the_whole_group(tmp_path: Path) -> None:
    pidfile = tmp_path / "pid"
    code = (
        "import subprocess, time\n"
        "c = subprocess.Popen(['sleep', '60'])\n"
        f"open({str(pidfile)!r}, 'w').write(str(c.pid))\n"
        "c.wait()\n"
    )
    event = threading.Event()
    result: list = []
    thread = threading.Thread(
        target=lambda: result.append(
            run_step([PY, "-c", code], name="g", interrupted=event, grace_seconds=20)
        )
    )
    thread.start()
    child = read_pid(pidfile)
    try:
        event.set()
        thread.join(timeout=60)
        assert not thread.is_alive()
        assert result[0].signal == signal.SIGTERM
        assert wait_for(lambda: not alive(child))
    finally:
        kill_quietly(child)


def test_graceful_leader_sends_term_only_to_the_leader(tmp_path: Path) -> None:
    pidfile = tmp_path / "pid"
    verdict = tmp_path / "veredito"
    ready = tmp_path / "pronto"
    code = (
        "import os, signal, subprocess, sys, time\n"
        "c = subprocess.Popen(['sleep', '60'])\n"
        f"open({str(pidfile)!r}, 'w').write(str(c.pid))\n"
        "def on_term(sig, frame):\n"
        "    time.sleep(1.0)\n"
        "    try:\n"
        "        os.kill(c.pid, 0)\n"
        "        ok = 'vivo'\n"
        "    except ProcessLookupError:\n"
        "        ok = 'morto'\n"
        f"    open({str(verdict)!r}, 'w').write(ok)\n"
        "    sys.exit(0)\n"
        "signal.signal(signal.SIGTERM, on_term)\n"
        f"open({str(ready)!r}, 'w').write('1')\n"
        "while True:\n"
        "    time.sleep(0.1)\n"
    )
    event = threading.Event()
    result: list = []
    thread = threading.Thread(
        target=lambda: result.append(
            run_step(
                [PY, "-c", code],
                name="lider",
                graceful="leader",
                grace_seconds=60,
                interrupted=event,
            )
        )
    )
    thread.start()
    child = read_pid(pidfile)
    try:
        assert wait_for(ready.exists)  # o handler já está instalado
        event.set()
        thread.join(timeout=90)
        assert not thread.is_alive()
        assert verdict.read_text() == "vivo"
        assert result[0].exit_code == 0
        # depois que o líder sai, o que sobrou no grupo é encerrado
        assert wait_for(lambda: not alive(child))
    finally:
        kill_quietly(child)


@pytest.mark.parametrize("mode", ["group", "leader"])
def test_term_ignored_escalates_to_kill_after_grace(tmp_path: Path, mode: str) -> None:
    ready = tmp_path / "pronto"
    code = (
        "import signal, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        f"open({str(ready)!r}, 'w').write('1')\n"
        "while True:\n"
        "    time.sleep(0.1)\n"
    )
    event = threading.Event()
    result: list = []
    thread = threading.Thread(
        target=lambda: result.append(
            run_step(
                [PY, "-c", code],
                name="teimoso",
                graceful=mode,  # type: ignore[arg-type]
                grace_seconds=1.0,
                interrupted=event,
            )
        )
    )
    thread.start()
    assert wait_for(ready.exists)  # o SIG_IGN já está instalado
    event.set()
    thread.join(timeout=60)
    assert not thread.is_alive()
    assert result[0].signal == signal.SIGKILL


def test_tracker_lists_the_running_step(tmp_path: Path) -> None:
    tracker = StepTracker()
    event = threading.Event()
    result: list = []
    thread = threading.Thread(
        target=lambda: result.append(
            run_step(
                [PY, "-c", "import time; time.sleep(60)"],
                name="rastreado",
                pausable=False,
                tracker=tracker,
                interrupted=event,
                grace_seconds=20,
            )
        )
    )
    thread.start()
    try:
        assert wait_for(lambda: len(tracker.active()) == 1)
        step = tracker.active()[0]
        assert step.name == "rastreado"
        assert not step.pausable
    finally:
        event.set()
        thread.join(timeout=60)
    assert tracker.active() == []
    assert not thread.is_alive()


# ------------------------------------------- descendente em sessão própria


@pytest.mark.parametrize("mode", ["group", "leader"])
@pytest.mark.parametrize("reason", ["prazo", "sinal"])
def test_termination_also_kills_a_descendant_in_its_own_session(
    tmp_path: Path, mode: str, reason: str
) -> None:
    pidfile = tmp_path / "pid"
    code = (
        "import subprocess, sys, time\n"
        "c = subprocess.Popen(\n"
        "    [sys.executable, '-c', 'import time; time.sleep(300)'],\n"
        "    start_new_session=True,\n"
        ")\n"
        f"open({str(pidfile)!r}, 'w').write(str(c.pid))\n"
        "time.sleep(300)\n"
    )
    clock = FakeClock()
    event = threading.Event()
    result: list = []
    thread = threading.Thread(
        target=lambda: result.append(
            run_step(
                [PY, "-c", code],
                name="neto",
                graceful=mode,  # type: ignore[arg-type]
                grace_seconds=20,
                deadline=Deadline(3.0, clock),
                interrupted=event,
            )
        )
    )
    thread.start()
    grandchild = read_pid(pidfile)
    try:
        assert alive(grandchild)
        if reason == "prazo":
            clock.now += 100
        else:
            event.set()
        thread.join(timeout=60)
        assert not thread.is_alive()
        assert result[0].timed_out is (reason == "prazo")
        assert wait_for(lambda: not alive(grandchild))
    finally:
        kill_quietly(grandchild)


def test_start_time_tells_a_reused_pid_apart(tmp_path: Path) -> None:
    folder = tmp_path / "7"
    folder.mkdir()
    fields = ["S", "1"] + ["0"] * 17 + ["12345"]
    (folder / "stat").write_text("7 (a b) " + " ".join(fields) + " 0\n")
    assert start_time(7, tmp_path) == 12345
    assert start_time(8, tmp_path) is None
    assert start_time(os.getpid()) is not None


# ------------------------------------------------------------ SIGCHLD ignorado


def test_step_reaped_by_the_kernel_is_not_reported_as_success(
    tmp_path: Path,
) -> None:
    previous = signal.signal(signal.SIGCHLD, signal.SIG_IGN)
    try:
        out = run_step(["false"], name="falha", poll=0.05)
    finally:
        signal.signal(signal.SIGCHLD, previous)
    assert out.exit_code != 0
    assert out.error is not None


# ------------------------------------------------------------------ start_step


def test_start_step_runs_in_background_and_waits(tmp_path: Path) -> None:
    flag = tmp_path / "parar"
    log = tmp_path / "passo.log"
    tracker = StepTracker()
    code = (
        "import os, time\n"
        "print('de pe')\n"
        "while not os.path.exists(os.environ['PARAR']):\n"
        "    time.sleep(0.05)\n"
    )
    handle = start_step(
        [PY, "-c", code],
        name="fundo",
        env_extra={"PARAR": str(flag)},
        pausable=False,
        tracker=tracker,
        log_path=log,
        poll=0.05,
    )
    try:
        assert handle.pid is not None
        assert handle.pgid == os.getpgid(handle.pid)
        assert handle.pgid != os.getpgrp()
        assert [s.pid for s in tracker.active()] == [handle.pid]
        assert not tracker.active()[0].pausable
        assert handle.wait(0.3) is None
        assert handle.outcome is None
        flag.write_text("x")
        out = handle.wait(60)
        assert out is not None and out.exit_code == 0
        assert out.pid == handle.pid
        assert handle.wait(0) is out
        assert tracker.active() == []
        assert "de pe" in log.read_text()
    finally:
        flag.write_text("x")
        handle.terminate(1)


def test_start_step_terminate_stops_the_group(tmp_path: Path) -> None:
    tracker = StepTracker()
    handle = start_step(
        [PY, "-c", "import time; time.sleep(300)"],
        name="longo",
        tracker=tracker,
        grace_seconds=20,
        poll=0.05,
    )
    out = handle.terminate()
    assert out.signal == signal.SIGTERM
    assert not out.timed_out
    assert tracker.active() == []
    assert handle.terminate() is out


def test_start_step_honors_the_interrupt_mark(tmp_path: Path) -> None:
    event = threading.Event()
    handle = start_step(
        [PY, "-c", "import time; time.sleep(300)"],
        name="marca",
        interrupted=event,
        grace_seconds=20,
        poll=0.05,
    )
    try:
        assert handle.wait(0.2) is None
        event.set()
        out = handle.wait(60)
        assert out is not None and out.interrupted
        assert out.exit_code == 143
    finally:
        handle.terminate(1)


def test_start_step_that_cannot_start_is_already_finished() -> None:
    handle = start_step(["/nao/existe/programa"], name="sumiu")
    assert handle.pid is None and handle.pgid is None
    out = handle.wait(0)
    assert out is not None and out.exit_code == 127
    assert handle.terminate() is out
