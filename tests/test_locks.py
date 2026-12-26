"""Travas por fonte, da rodada e a recuperação de órfã.

Os processos "donos" são sempre filhos criados pelo próprio teste, e os sinais só vão
a PIDs que o teste criou. As esperas têm margens largas: a máquina pode estar cheia.
"""

from __future__ import annotations

import fcntl
import json
import os
import select
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from quantilica.runner.locks import (
    Busy,
    HeldRoundLock,
    HeldSourceLock,
    LockNotHeld,
    RoundLock,
    SourceLock,
    SourceMeta,
    group_members,
    kill_orphan_group,
    process_starttime,
    process_state,
    read_proc_locks,
)
from quantilica.runner.paths import Folders

WAIT = 60.0

_FOLDERS_SNIPPET = """
import sys
from pathlib import Path
from quantilica.runner.paths import Folders
b = Path(sys.argv[1])
f = Folders(pasta=b, bruto=b / "bruto", trabalho=b / "trabalho", lake=b / "lake",
            ledger=b / "ledger", travas=b / "travas", estado=b / "estado",
            geracoes=b / "geracoes")
"""

#: Dono da trava da fonte: toma, anuncia o PID e espera.
_HOLDER = (
    _FOLDERS_SNIPPET
    + """
import time
from quantilica.runner.locks import SourceLock
held = SourceLock(f, sys.argv[2], command="filho", run_uid=sys.argv[3]).acquire()
print("ready", flush=True)
time.sleep(600)
"""
)

#: Segura só o flock, sem gravar .meta (o intervalo entre o flock e a gravação).
_RAW_HOLDER = """
import fcntl, os, sys, time
os.makedirs(os.path.dirname(sys.argv[1]), exist_ok=True)
fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
fcntl.flock(fd, fcntl.LOCK_EX)
print("ready", flush=True)
time.sleep(600)
"""

#: Dono que cria um filho em sessão própria (como um stream) e depois espera.
_HOLDER_WITH_CHILD = (
    _FOLDERS_SNIPPET
    + """
import subprocess, time
from quantilica.runner.locks import SourceLock
held = SourceLock(f, sys.argv[2], command="filho", run_uid=sys.argv[3]).acquire()
kid = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"],
                       start_new_session=True)
print("ready", kid.pid, flush=True)
time.sleep(600)
"""
)

#: Dono da trava compartilhada da rodada.
_ROUND_HOLDER = (
    _FOLDERS_SNIPPET
    + """
import time
from quantilica.runner.locks import RoundLock
held = RoundLock(f).acquire_shared()
print("ready", flush=True)
time.sleep(600)
"""
)

#: Parece um ``quantilica ingest stream`` pela linha de comando; opcionalmente
#: ignora ``SIGTERM``.
_STREAM = """
import signal, sys, time
if sys.argv[1] == "ignore":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
print("ready", flush=True)
time.sleep(600)
"""


def make_folders(base: Path) -> Folders:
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


class Spawner:
    """Cria processos filhos e garante que nenhum sobra ao fim do teste."""

    def __init__(self) -> None:
        self.procs: list[subprocess.Popen[str]] = []
        self.extra_pids: list[int] = []

    def start(self, code: str, *args: str) -> tuple[subprocess.Popen[str], list[str]]:
        proc = subprocess.Popen(
            [sys.executable, "-c", code, *args],
            stdout=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        self.procs.append(proc)
        assert proc.stdout is not None
        ready, _, _ = select.select([proc.stdout], [], [], WAIT)
        assert ready, "o filho não anunciou que estava pronto"
        words = proc.stdout.readline().split()
        assert words and words[0] == "ready", words
        return proc, words[1:]

    def cleanup(self) -> None:
        for pid in self.extra_pids:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=WAIT)
            if proc.stdout is not None:
                proc.stdout.close()


@pytest.fixture
def spawn() -> Iterator[Spawner]:
    spawner = Spawner()
    try:
        yield spawner
    finally:
        spawner.cleanup()


@pytest.fixture
def folders(tmp_path: Path) -> Folders:
    return make_folders(tmp_path / "dados")


def wait_for(predicate: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + WAIT
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError(f"esperando {what}")


def stop_and_wait(proc: subprocess.Popen[str]) -> None:
    os.kill(proc.pid, signal.SIGSTOP)
    wait_for(lambda: process_state(proc.pid) == "T", "o filho parar")


def meta_of(folders: Folders, source: str) -> dict[str, object]:
    return json.loads(folders.source_meta(source).read_text())


def acquire_held(lock: SourceLock) -> HeldSourceLock:
    held = lock.acquire()
    assert isinstance(held, HeldSourceLock), held
    return held


def alive(pid: int) -> bool:
    return process_state(pid) not in (None, "Z", "X")


# --- Tomada livre e .meta --------------------------------------------------------


def test_free_lock_writes_meta_with_starttime(folders: Folders) -> None:
    held = acquire_held(SourceLock(folders, "ibge", command="run ibge", run_uid="u1"))
    meta = meta_of(folders, "ibge")
    assert meta["versao"] == 1
    assert meta["pid"] == os.getpid()
    assert meta["starttime"] == process_starttime(os.getpid())
    assert meta["pgid"] == os.getpgrp()
    assert meta["run_uid"] == "u1"
    assert meta["comando"] == "run ibge"
    assert meta["stream_pgid"] is None
    assert str(meta["iniciada_em"]).endswith("Z")
    held.release()
    assert not folders.source_meta("ibge").exists()


def test_lock_file_descriptor_is_not_inheritable(folders: Folders) -> None:
    held = acquire_held(SourceLock(folders, "ibge"))
    fd = held._fd  # noqa: SLF001
    assert fd is not None
    assert os.get_inheritable(fd) is False
    held.release()


def test_release_twice_is_harmless_and_require_held_raises(folders: Folders) -> None:
    held = acquire_held(SourceLock(folders, "ibge"))
    held.require_held()
    held.release()
    held.release()
    assert not held.held
    with pytest.raises(LockNotHeld):
        held.require_held()
    with pytest.raises(LockNotHeld):
        held.set_stream_pgid(5000)


def test_set_stream_pgid_is_persisted_and_validated(folders: Folders) -> None:
    held = acquire_held(SourceLock(folders, "ibge"))
    held.set_stream_pgid(4321)
    assert meta_of(folders, "ibge")["stream_pgid"] == 4321
    held.set_stream_pgid(None)
    assert meta_of(folders, "ibge")["stream_pgid"] is None
    for bad in (0, 1, -3):
        with pytest.raises(ValueError):
            held.set_stream_pgid(bad)
    held.release()


def test_meta_is_only_removed_by_who_wrote_it(folders: Folders) -> None:
    held = acquire_held(SourceLock(folders, "ibge", run_uid="meu"))
    # outro processo gravou um .meta depois do nosso: não o apagamos
    folders.source_meta("ibge").write_text(
        SourceMeta(
            pid=1, starttime=1, pgid=1, run_uid="alheio", started_at="", command=""
        ).to_json()
    )
    held.release()
    assert meta_of(folders, "ibge")["run_uid"] == "alheio"


def test_skipped_round_does_not_erase_the_active_meta(
    folders: Folders, spawn: Spawner
) -> None:
    proc, _ = spawn.start(_HOLDER, str(folders.pasta), "ibge", "dono")
    before = folders.source_meta("ibge").read_text()
    busy = SourceLock(folders, "ibge", run_uid="outro").acquire()
    assert isinstance(busy, Busy)
    assert folders.source_meta("ibge").read_text() == before
    assert meta_of(folders, "ibge")["pid"] == proc.pid


def test_corrupt_meta_is_ignored(folders: Folders) -> None:
    folders.source_meta("ibge").parent.mkdir(parents=True)
    folders.source_meta("ibge").write_text("{não é json")
    held = acquire_held(SourceLock(folders, "ibge", run_uid="novo"))
    assert meta_of(folders, "ibge")["run_uid"] == "novo"
    held.release()


# --- Dois processos ----------------------------------------------------------------


def test_second_process_sees_busy(folders: Folders, spawn: Spawner) -> None:
    proc, _ = spawn.start(_HOLDER, str(folders.pasta), "ibge", "dono")
    busy = SourceLock(folders, "ibge").acquire()
    assert isinstance(busy, Busy)
    assert busy.reason == "sobreposicao"
    assert busy.pid == proc.pid
    assert busy.since == meta_of(folders, "ibge")["iniciada_em"]
    assert alive(proc.pid)


def test_orphan_child_does_not_hold_the_lock(folders: Folders, spawn: Spawner) -> None:
    holder, words = spawn.start(_HOLDER_WITH_CHILD, str(folders.pasta), "ibge", "dono")
    kid = int(words[0])
    spawn.extra_pids.append(kid)
    assert alive(kid)
    holder.kill()
    holder.wait(timeout=WAIT)
    # o filho em sessão própria segue vivo, mas não herdou o descritor da trava
    assert alive(kid)
    held = acquire_held(SourceLock(folders, "ibge", run_uid="novo"))
    assert meta_of(folders, "ibge")["run_uid"] == "novo"
    held.release()


def test_stopped_owner_is_orphan_and_killed(folders: Folders, spawn: Spawner) -> None:
    proc, _ = spawn.start(_HOLDER, str(folders.pasta), "ibge", "dono")
    stop_and_wait(proc)
    held = acquire_held(SourceLock(folders, "ibge", run_uid="novo"))
    assert proc.wait(timeout=WAIT) == -signal.SIGKILL
    assert meta_of(folders, "ibge")["run_uid"] == "novo"
    held.release()


def test_stopped_owner_with_stream_group_kills_the_group(
    folders: Folders, spawn: Spawner
) -> None:
    holder, _ = spawn.start(_HOLDER, str(folders.pasta), "ibge", "dono")
    stream, _ = spawn.start(_STREAM, "normal", "quantilica", "ingest", "stream")
    # o .meta do dono passa a apontar para o grupo do stream
    meta = SourceMeta.from_json(folders.source_meta("ibge").read_text())
    assert meta is not None
    folders.source_meta("ibge").write_text(
        SourceMeta(
            pid=meta.pid,
            starttime=meta.starttime,
            pgid=meta.pgid,
            run_uid=meta.run_uid,
            started_at=meta.started_at,
            command=meta.command,
            stream_pgid=stream.pid,
        ).to_json()
    )
    stop_and_wait(holder)
    held = acquire_held(SourceLock(folders, "ibge", term_wait=WAIT))
    assert stream.wait(timeout=WAIT) == -signal.SIGTERM
    held.release()


# --- PID reutilizado, dono não provado, meta velho ---------------------------------


def test_pid_reuse_is_not_killed(folders: Folders, spawn: Spawner) -> None:
    holder, _ = spawn.start(_HOLDER, str(folders.pasta), "ibge", "dono")
    bystander, _ = spawn.start(_STREAM, "normal")
    stop_and_wait(bystander)
    # o .meta cita o PID de outro processo, vivo e parado, com outro starttime
    real = process_starttime(bystander.pid)
    assert real is not None
    folders.source_meta("ibge").write_text(
        SourceMeta(
            pid=bystander.pid,
            starttime=real + 12345,
            pgid=bystander.pid,
            run_uid="antigo",
            started_at="2020-01-01T00:00:00Z",
            command="",
            stream_pgid=None,
        ).to_json()
    )
    busy = SourceLock(folders, "ibge").acquire()
    assert isinstance(busy, Busy)
    # o dono verdadeiro vem do inode e está saudável; o PID reutilizado fica em paz
    assert busy.reason == "sobreposicao"
    assert busy.pid == holder.pid
    assert busy.since is None
    assert process_state(bystander.pid) == "T"
    assert holder.poll() is None


def test_unproven_owner_is_indeterminate_and_untouched(
    folders: Folders, spawn: Spawner, tmp_path: Path
) -> None:
    holder, _ = spawn.start(_HOLDER, str(folders.pasta), "ibge", "dono")
    bystander, _ = spawn.start(_STREAM, "normal")
    stop_and_wait(bystander)
    start = process_starttime(bystander.pid)
    assert start is not None
    # o .meta cita um processo vivo e parado que não tem o .lock aberto, e o
    # /proc/locks não mostra ninguém: não há dono provado
    meta = SourceMeta(
        pid=bystander.pid,
        starttime=start,
        pgid=bystander.pid,
        run_uid="alheio",
        started_at="2020-01-01T00:00:00Z",
        command="",
        stream_pgid=bystander.pid,
    )
    folders.source_meta("ibge").write_text(meta.to_json())
    empty = tmp_path / "locks-vazio"
    empty.write_text("")
    busy = SourceLock(folders, "ibge", locks_file=empty).acquire()
    assert isinstance(busy, Busy)
    assert busy.reason == "indeterminada"
    assert process_state(bystander.pid) == "T"
    assert holder.poll() is None
    assert SourceMeta.from_json(folders.source_meta("ibge").read_text()) == meta


def test_stale_meta_in_flock_gap_is_ignored(folders: Folders, spawn: Spawner) -> None:
    # um dono anterior morreu e deixou o .meta; o dono novo já tem o flock, mas ainda
    # não gravou o seu
    ghost = subprocess.Popen([sys.executable, "-c", "pass"])
    ghost.wait(timeout=WAIT)
    folders.source_meta("ibge").parent.mkdir(parents=True)
    old = SourceMeta(
        pid=ghost.pid,
        starttime=1,
        pgid=ghost.pid,
        run_uid="morto",
        started_at="2020-01-01T00:00:00Z",
        command="",
        stream_pgid=ghost.pid,
    )
    folders.source_meta("ibge").write_text(old.to_json())
    holder, _ = spawn.start(_RAW_HOLDER, str(folders.source_lock("ibge")))
    busy = SourceLock(folders, "ibge").acquire()
    assert isinstance(busy, Busy)
    assert busy.reason == "sobreposicao"
    assert busy.pid == holder.pid
    assert busy.since is None  # o .meta velho não é do dono
    assert SourceMeta.from_json(folders.source_meta("ibge").read_text()) == old


def test_free_lock_with_dead_owner_meta_kills_stream_group(
    folders: Folders, spawn: Spawner
) -> None:
    stream, _ = spawn.start(_STREAM, "normal", "quantilica", "ingest", "stream")
    ghost = subprocess.Popen([sys.executable, "-c", "pass"])
    ghost.wait(timeout=WAIT)
    folders.source_meta("ibge").parent.mkdir(parents=True)
    folders.source_meta("ibge").write_text(
        SourceMeta(
            pid=ghost.pid,
            starttime=process_starttime(os.getpid()) or 1,
            pgid=ghost.pid,
            run_uid="morto",
            started_at="2020-01-01T00:00:00Z",
            command="",
            stream_pgid=stream.pid,
        ).to_json()
    )
    held = acquire_held(SourceLock(folders, "ibge", term_wait=WAIT))
    assert stream.wait(timeout=WAIT) == -signal.SIGTERM
    held.release()


def test_free_lock_with_zombie_owner_counts_as_dead(
    folders: Folders, spawn: Spawner
) -> None:
    stream, _ = spawn.start(_STREAM, "normal", "quantilica", "ingest", "stream")
    zombie = subprocess.Popen([sys.executable, "-c", "pass"])
    wait_for(lambda: process_state(zombie.pid) == "Z", "o filho virar zumbi")
    start = process_starttime(zombie.pid)
    assert start is not None
    folders.source_meta("ibge").parent.mkdir(parents=True)
    folders.source_meta("ibge").write_text(
        SourceMeta(
            pid=zombie.pid,
            starttime=start,
            pgid=zombie.pid,
            run_uid="zumbi",
            started_at="",
            command="",
            stream_pgid=stream.pid,
        ).to_json()
    )
    held = acquire_held(SourceLock(folders, "ibge", term_wait=WAIT))
    assert stream.wait(timeout=WAIT) == -signal.SIGTERM
    held.release()
    zombie.wait(timeout=WAIT)


def test_free_lock_with_live_owner_meta_spares_the_stream(
    folders: Folders, spawn: Spawner
) -> None:
    stream, _ = spawn.start(_STREAM, "normal", "quantilica", "ingest", "stream")
    me = os.getpid()
    folders.source_meta("ibge").parent.mkdir(parents=True)
    folders.source_meta("ibge").write_text(
        SourceMeta(
            pid=me,
            starttime=process_starttime(me) or 1,
            pgid=me,
            run_uid="eu",
            started_at="",
            command="",
            stream_pgid=stream.pid,
        ).to_json()
    )
    held = acquire_held(SourceLock(folders, "ibge"))
    assert stream.poll() is None
    held.release()


# --- kill_orphan_group -------------------------------------------------------------


@pytest.mark.parametrize("bad", [None, 0, 1, -1, -5, True, "123", 3.0])
def test_kill_orphan_group_refuses_invalid_pgid(bad: object) -> None:
    assert kill_orphan_group(bad) == "recusado"


def test_kill_orphan_group_refuses_own_group() -> None:
    assert kill_orphan_group(os.getpgrp()) == "recusado"


def test_kill_orphan_group_ignores_missing_group() -> None:
    ghost = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
    ghost.wait(timeout=WAIT)
    assert kill_orphan_group(ghost.pid) == "ausente"


def test_kill_orphan_group_spares_groups_that_are_not_a_stream(
    spawn: Spawner,
) -> None:
    other, _ = spawn.start(_STREAM, "normal", "outra", "coisa")
    assert kill_orphan_group(other.pid) == "outro_grupo"
    assert other.poll() is None
    assert group_members(other.pid) == [other.pid]


def test_kill_orphan_group_escalates_to_sigkill(spawn: Spawner) -> None:
    stream, _ = spawn.start(_STREAM, "ignore", "quantilica", "ingest", "stream")
    assert kill_orphan_group(stream.pid, term_wait=1.0) == "morto"
    assert stream.wait(timeout=WAIT) == -signal.SIGKILL


# --- /proc/locks e o dispositivo diferente -----------------------------------------


def test_proc_locks_parser_ignores_the_device(tmp_path: Path) -> None:
    sample = tmp_path / "locks"
    sample.write_text(
        "1: FLOCK  ADVISORY  WRITE 1364 00:1f:3973 0 EOF\n"
        "2: POSIX  ADVISORY  READ 5507 00:24:16664 1073741826 1073742335\n"
        "3: FLOCK  ADVISORY  WRITE 77 99:99:42 0 EOF\n"
        "4: OFDLCK ADVISORY  READ 8 00:24:7 0 EOF\n"
        "lixo\n"
    )
    assert read_proc_locks(sample) == [(1364, 3973), (77, 42)]
    assert read_proc_locks(tmp_path / "nao-existe") == []


def test_foreign_device_number_in_simulated_proc_locks(
    folders: Folders, spawn: Spawner, tmp_path: Path
) -> None:
    holder, _ = spawn.start(_RAW_HOLDER, str(folders.source_lock("ibge")))
    inode = folders.source_lock("ibge").stat().st_ino
    fake = tmp_path / "locks"
    fake.write_text(f"1: FLOCK  ADVISORY  WRITE {holder.pid} 00:ff:{inode} 0 EOF\n")
    busy = SourceLock(folders, "ibge", locks_file=fake).acquire()
    assert isinstance(busy, Busy)
    assert busy.reason == "sobreposicao"
    assert busy.pid == holder.pid


@pytest.mark.fs_real
def test_foreign_device_number_in_proc_locks(spawn: Spawner) -> None:
    root = os.environ.get("QUANTILICA_TEST_FS_DIR")
    if not root:
        pytest.skip("QUANTILICA_TEST_FS_DIR não definida")
    base = Path(root) / f"locks-{os.getpid()}-{time.monotonic_ns()}"
    folders = make_folders(base)
    try:
        holder, _ = spawn.start(_HOLDER, str(base), "ibge", "dono")
        busy = SourceLock(folders, "ibge").acquire()
        # uma trava viva nunca é tratada como órfã, mesmo se o dispositivo de
        # /proc/locks difere do st_dev
        assert isinstance(busy, Busy)
        assert busy.reason == "sobreposicao"
        assert busy.pid == holder.pid
        stop_and_wait(holder)
        held = acquire_held(SourceLock(folders, "ibge", run_uid="novo"))
        assert holder.wait(timeout=WAIT) == -signal.SIGKILL
        held.release()
    finally:
        spawn.cleanup()
        for path in sorted(base.rglob("*"), reverse=True):
            path.rmdir() if path.is_dir() else path.unlink()
        if base.exists():
            base.rmdir()


# --- Rodada e barreira de atualização ---------------------------------------------


def acquire_round(lock: RoundLock, **kw: float) -> HeldRoundLock:
    held = lock.acquire_shared(**kw)
    assert isinstance(held, HeldRoundLock), held
    return held


class FakeTime:
    """Relógio e sono falsos: dormir só avança o relógio."""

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


def test_rounds_share_and_update_is_refused(folders: Folders) -> None:
    a = acquire_round(RoundLock(folders))
    b = acquire_round(RoundLock(folders))
    refused = RoundLock(folders).acquire_exclusive()
    assert isinstance(refused, Busy)
    assert refused.reason == "rodada"
    a.release()
    still = RoundLock(folders).acquire_exclusive()
    assert isinstance(still, Busy)
    b.release()
    exclusive = RoundLock(folders).acquire_exclusive()
    assert isinstance(exclusive, HeldRoundLock)
    assert exclusive.exclusive
    exclusive.release()


def test_round_in_another_process_blocks_the_update(
    folders: Folders, spawn: Spawner
) -> None:
    spawn.start(_ROUND_HOLDER, str(folders.pasta))
    refused = RoundLock(folders).acquire_exclusive()
    assert isinstance(refused, Busy)
    assert refused.reason == "rodada"


def test_waiting_update_raises_the_barrier_and_turns_rounds_away(
    folders: Folders,
) -> None:
    running = acquire_round(RoundLock(folders))
    fake = FakeTime()
    seen: list[Busy | HeldRoundLock] = []

    def probe() -> None:
        seen.append(RoundLock(folders).acquire_shared(wait=0.0))

    fake.on_sleep = probe
    updater = RoundLock(folders, sleep=fake.sleep, clock=fake.clock)
    result = updater.acquire_exclusive(wait=12.0, step=5.0)
    assert isinstance(result, Busy)
    assert result.reason == "rodada"
    assert fake.sleeps == [5.0, 5.0, 2.0]
    # com a barreira de pé, a rodada nova desiste
    assert all(isinstance(s, Busy) and s.reason == "atualizacao" for s in seen)
    # vencido o prazo, a barreira foi solta
    again = acquire_round(RoundLock(folders))
    again.release()
    running.release()


def test_waiting_update_succeeds_when_the_round_ends(folders: Folders) -> None:
    running = acquire_round(RoundLock(folders))
    fake = FakeTime()
    fake.on_sleep = running.release
    updater = RoundLock(folders, sleep=fake.sleep, clock=fake.clock)
    result = updater.acquire_exclusive(wait=60.0)
    assert isinstance(result, HeldRoundLock)
    # com a troca em curso (LOCK_EX), a rodada nova desiste e não entra
    during = RoundLock(folders).acquire_shared(wait=0.0)
    assert isinstance(during, Busy)
    assert during.reason == "atualizacao"
    result.release()
    after = acquire_round(RoundLock(folders))
    after.release()


def test_two_waiting_updates_do_not_stack(folders: Folders) -> None:
    running = acquire_round(RoundLock(folders))
    fake = FakeTime()
    inner: list[Busy | HeldRoundLock] = []

    other = FakeTime()

    def second() -> None:
        inner.append(
            RoundLock(folders, sleep=other.sleep, clock=other.clock).acquire_exclusive(
                wait=5.0
            )
        )

    fake.on_sleep = second
    first = RoundLock(folders, sleep=fake.sleep, clock=fake.clock)
    outcome = first.acquire_exclusive(wait=6.0, step=3.0)
    assert isinstance(outcome, Busy)
    assert inner
    assert all(isinstance(b, Busy) and b.reason == "atualizacao" for b in inner)
    running.release()


def test_update_waits_out_a_round_that_is_only_checking_the_barrier(
    folders: Folders,
) -> None:
    folders.updating_lock.parent.mkdir(parents=True, exist_ok=True)
    checking = os.open(folders.updating_lock, os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(checking, fcntl.LOCK_SH)  # a rodada conferindo a barreira
    fake = FakeTime()
    sleeps_seen: list[int] = []

    def release_check() -> None:
        sleeps_seen.append(1)
        if len(sleeps_seen) == 3:
            os.close(checking)

    fake.on_sleep = release_check
    updater = RoundLock(folders, sleep=fake.sleep, clock=fake.clock)
    result = updater.acquire_exclusive(wait=30.0)
    assert isinstance(result, HeldRoundLock)
    assert len(fake.sleeps) == 3
    result.release()


def test_update_gives_up_on_a_barrier_that_stays_taken(folders: Folders) -> None:
    folders.updating_lock.parent.mkdir(parents=True, exist_ok=True)
    other = os.open(folders.updating_lock, os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(other, fcntl.LOCK_EX)
    try:
        fake = FakeTime()
        updater = RoundLock(folders, sleep=fake.sleep, clock=fake.clock)
        result = updater.acquire_exclusive(wait=30.0)
        assert isinstance(result, Busy) and result.reason == "atualizacao"
        assert 0 < sum(fake.sleeps) <= 1.5  # insistiu, mas por pouco tempo
    finally:
        os.close(other)


def test_round_lock_files_use_the_configured_paths(folders: Folders) -> None:
    held = acquire_round(RoundLock(folders))
    assert folders.round_lock.exists()
    assert folders.updating_lock.exists()
    probe = os.open(folders.round_lock, os.O_RDWR)
    with pytest.raises(BlockingIOError):
        fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
    os.close(probe)
    held.release()
