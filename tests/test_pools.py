"""Slots de pool: tomada, fila, espera máxima e liberação."""

from __future__ import annotations

import os
import select
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from quantilica.runner.paths import Folders
from quantilica.runner.pools import HeldSlot, PoolSlots, Timeout

WAIT = 60.0

_SLOT_HOLDER = """
import sys, time
from pathlib import Path
from quantilica.runner.paths import Folders
from quantilica.runner.pools import PoolSlots
b = Path(sys.argv[1])
f = Folders(pasta=b, bruto=b / "bruto", trabalho=b / "trabalho", lake=b / "lake",
            ledger=b / "ledger", travas=b / "travas", estado=b / "estado",
            geracoes=b / "geracoes")
held = PoolSlots(f, sys.argv[2], 1, 0.0).acquire()
print("ready", getattr(held, "number", "none"), flush=True)
time.sleep(600)
"""


@pytest.fixture
def folders(tmp_path: Path) -> Folders:
    base = tmp_path / "dados"
    return Folders(
        pasta=base,
        bruto=base / "bruto",
        trabalho=base / "trabalho",
        lake=base / "lake",
        ledger=base / "ledger",
        travas=base / "travas",
        estado=base / "estado",
        geracoes=base / "geracoes",
    )


class FakeTime:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []
        self.on_sleep: Callable[[], None] | None = None

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        if self.on_sleep is not None:
            self.on_sleep()


def pool(folders: Folders, fake: FakeTime, slots: int, wait: float, name: str = "p"):
    return PoolSlots(folders, name, slots, wait, sleep=fake.sleep, clock=fake.clock)


def slot(result: HeldSlot | Timeout) -> HeldSlot:
    assert isinstance(result, HeldSlot), result
    return result


@pytest.fixture
def child() -> Iterator[list[subprocess.Popen[str]]]:
    procs: list[subprocess.Popen[str]] = []
    yield procs
    for proc in procs:
        proc.kill()
        proc.wait(timeout=WAIT)
        if proc.stdout is not None:
            proc.stdout.close()


def test_takes_slots_in_order_and_names_the_files(folders: Folders) -> None:
    fake = FakeTime()
    p = pool(folders, fake, 2, 0.0, "heavy-io")
    first, second = slot(p.acquire()), slot(p.acquire())
    assert (first.number, second.number) == (0, 1)
    assert folders.pool_slot("heavy-io", 0).exists()
    assert folders.pool_slot("heavy-io", 1).exists()
    assert not folders.pool_slot("heavy-io", 2).exists()
    first.release()
    second.release()


def test_full_pool_times_out_without_sleeping_when_wait_is_zero(
    folders: Folders,
) -> None:
    fake = FakeTime()
    p = pool(folders, fake, 1, 0.0)
    held = slot(p.acquire())
    result = p.acquire()
    assert isinstance(result, Timeout)
    assert result.pool == "p"
    assert fake.sleeps == []
    held.release()


def test_waits_in_steps_until_max_wait_then_times_out(folders: Folders) -> None:
    fake = FakeTime()
    p = pool(folders, fake, 1, 7.0)
    held = slot(p.acquire())
    waiting: list[int] = []
    result = p.acquire(on_wait=lambda: waiting.append(1))
    assert isinstance(result, Timeout)
    assert fake.sleeps == [2.0, 2.0, 2.0, 1.0]
    assert result.waited == pytest.approx(7.0)
    assert waiting == [1]
    assert "p" in result.message
    held.release()


def test_slot_freed_while_waiting_is_taken_and_queue_time_reported(
    folders: Folders,
) -> None:
    fake = FakeTime()
    p = pool(folders, fake, 1, 100.0)
    held = slot(p.acquire())
    count = 0

    def free_after_two() -> None:
        nonlocal count
        count += 1
        if count == 2:
            held.release()

    fake.on_sleep = free_after_two
    got = slot(p.acquire())
    assert got.waited == pytest.approx(4.0)
    got.release()


def test_release_frees_the_slot_and_is_idempotent(folders: Folders) -> None:
    fake = FakeTime()
    p = pool(folders, fake, 1, 0.0)
    held = slot(p.acquire())
    assert held.held
    held.release()
    held.release()
    assert not held.held
    slot(p.acquire()).release()


def test_context_manager_releases(folders: Folders) -> None:
    fake = FakeTime()
    p = pool(folders, fake, 1, 0.0)
    with slot(p.acquire()):
        assert isinstance(p.acquire(), Timeout)
    slot(p.acquire()).release()


def test_pools_are_independent(folders: Folders) -> None:
    fake = FakeTime()
    a = slot(pool(folders, fake, 1, 0.0, "cpu-analysis").acquire())
    b = slot(pool(folders, fake, 1, 0.0, "heavy-io").acquire())
    a.release()
    b.release()


def test_slot_descriptor_is_not_inheritable(folders: Folders) -> None:
    held = slot(pool(folders, FakeTime(), 1, 0.0).acquire())
    fd = held._fd  # noqa: SLF001
    assert fd is not None
    assert os.get_inheritable(fd) is False
    held.release()


def test_invalid_slot_count_is_rejected(folders: Folders) -> None:
    with pytest.raises(ValueError):
        PoolSlots(folders, "p", 0, 1.0)


def test_slot_held_by_another_process_is_busy_and_freed_on_death(
    folders: Folders, child: list[subprocess.Popen[str]]
) -> None:
    proc = subprocess.Popen(
        [sys.executable, "-c", _SLOT_HOLDER, str(folders.pasta), "p"],
        stdout=subprocess.PIPE,
        text=True,
    )
    child.append(proc)
    assert proc.stdout is not None
    ready, _, _ = select.select([proc.stdout], [], [], WAIT)
    assert ready
    assert proc.stdout.readline().split() == ["ready", "0"]
    p = pool(folders, FakeTime(), 1, 0.0)
    assert isinstance(p.acquire(), Timeout)
    proc.kill()
    proc.wait(timeout=WAIT)
    slot(p.acquire()).release()
