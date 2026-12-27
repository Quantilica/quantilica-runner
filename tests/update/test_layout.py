"""Layout das gerações: ids, montagem, troca atômica, volta, retenção e varredura."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
import time
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from quantilica.runner.generations import layout
from quantilica.runner.generations.current import resolve_current
from quantilica.runner.generations.layout import (
    CHECKED_NAME,
    MOUNTING_NAME,
    NoRollbackTarget,
    UpdateLock,
    UpdateLockBusy,
    apply_retention,
    begin_generation,
    current_id,
    generation_usable,
    generations_in_use,
    history_stack,
    make_generation_id,
    promote,
    rollback,
    rollback_target,
    seal_generation,
    sweep_dead_mountings,
    switch_current,
    usable_generations,
)
from quantilica.runner.locks import process_starttime

T0 = datetime(2026, 12, 26, 14, 11, 29, tzinfo=UTC)
SHA = "ea5302ce" + "0" * 56


def gid(n: int) -> str:
    return make_generation_id(SHA, T0 + timedelta(hours=n))


def make_usable(base: Path, gen_id: str) -> Path:
    folder = base / gen_id
    (folder / "venv" / "bin").mkdir(parents=True)
    for name in ("python", "quantilica"):
        exe = folder / "venv" / "bin" / name
        exe.write_text("#!/bin/sh\n")
        exe.chmod(0o755)
    (folder / "geracao.json").write_text(json.dumps({"id": gen_id}))
    (folder / CHECKED_NAME).write_text("")
    return folder


def dead_owner() -> tuple[int, int]:
    """Pid e starttime de um processo que este teste criou e já encerrou."""
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    starttime = process_starttime(child.pid)
    assert starttime is not None
    child.kill()
    child.wait()
    return child.pid, starttime


def mount_dead(base: Path, gen_id: str, owner: tuple[int, int] | None = None) -> Path:
    folder = base / gen_id
    (folder / "venv").mkdir(parents=True)
    (folder / "venv" / "arquivo").write_text("x")
    pid, starttime = owner or dead_owner()
    (folder / MOUNTING_NAME).write_text(
        json.dumps({"pid": pid, "starttime": starttime})
    )
    return folder


# --- id e usabilidade -----------------------------------------------------------


def test_id_is_utc_and_has_lock_prefix() -> None:
    local = datetime(2026, 12, 26, 11, 11, 29, tzinfo=timezone(timedelta(hours=-3)))
    assert make_generation_id(SHA, local) == "20261226T141129-ea5302ce"


def test_id_rejects_naive_time_and_bad_sha() -> None:
    with pytest.raises(ValueError):
        make_generation_id(SHA, datetime(2026, 1, 1))
    with pytest.raises(ValueError):
        make_generation_id("xyz", T0)


def test_usable_needs_every_piece(tmp_path: Path) -> None:
    folder = make_usable(tmp_path, gid(0))
    assert generation_usable(folder)
    (folder / CHECKED_NAME).unlink()
    assert not generation_usable(folder)
    (folder / CHECKED_NAME).write_text("")
    (folder / "venv" / "bin" / "quantilica").chmod(0o644)
    assert not generation_usable(folder)
    (folder / "venv" / "bin" / "quantilica").chmod(0o755)
    (folder / "geracao.json").unlink()
    assert not generation_usable(folder)


def test_usable_follows_a_python_that_is_a_link(tmp_path: Path) -> None:
    folder = make_usable(tmp_path, gid(0))
    real = tmp_path / "interpretador"
    real.write_text("#!/bin/sh\n")
    real.chmod(0o755)
    python = folder / "venv" / "bin" / "python"
    python.unlink()
    python.symlink_to(real)
    assert generation_usable(folder)
    real.unlink()
    assert not generation_usable(folder)


def test_usable_refuses_a_folder_with_a_bad_name(tmp_path: Path) -> None:
    folder = make_usable(tmp_path, "qualquer")
    assert not generation_usable(folder)


# --- montagem e ordem de gravação --------------------------------------------------


def test_begin_records_pid_and_starttime(tmp_path: Path) -> None:
    new = begin_generation(tmp_path, gid(0))
    data = json.loads((new.path / MOUNTING_NAME).read_text())
    assert data == {"pid": os.getpid(), "starttime": process_starttime(os.getpid())}
    with pytest.raises(FileExistsError):
        begin_generation(tmp_path, gid(0))


def test_seal_order_is_json_chmod_checked_then_mounting_removed(
    tmp_path: Path,
) -> None:
    new = begin_generation(tmp_path, gid(0))
    seen: dict[str, bool] = {}

    def chmod(folder: Path) -> None:
        seen["json"] = (folder / "geracao.json").exists()
        seen["checked"] = (folder / CHECKED_NAME).exists()
        seen["mounting"] = (folder / MOUNTING_NAME).exists()

    new.seal({"versao": 1, "id": new.id}, chmod=chmod)
    assert seen == {"json": True, "checked": False, "mounting": True}
    assert (new.path / CHECKED_NAME).exists()
    assert not (new.path / MOUNTING_NAME).exists()
    assert json.loads((new.path / "geracao.json").read_text())["id"] == new.id


def test_seal_failure_in_chmod_leaves_no_checked_mark(tmp_path: Path) -> None:
    new = begin_generation(tmp_path, gid(0))

    def boom(folder: Path) -> None:
        raise RuntimeError("falhou")

    with pytest.raises(RuntimeError):
        seal_generation(new.path, {"id": new.id}, chmod=boom)
    assert not (new.path / CHECKED_NAME).exists()
    assert (new.path / MOUNTING_NAME).exists()


def test_exception_removes_the_folder_it_created(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError), begin_generation(tmp_path, gid(0)) as new:
        (new.path / "venv").mkdir()
        raise RuntimeError("falhou")
    assert not (tmp_path / gid(0)).exists()


def test_disarmed_generation_survives_an_exception(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError), begin_generation(tmp_path, gid(0)) as new:
        new.disarm()
        raise RuntimeError("depois da troca")
    assert (tmp_path / gid(0)).exists()


def test_discard_only_removes_what_this_run_created(tmp_path: Path) -> None:
    folder = make_usable(tmp_path, gid(0))
    from quantilica.runner.generations.layout import NewGeneration

    NewGeneration(tmp_path, gid(0), created=False).discard()
    assert folder.exists()


# --- troca ---------------------------------------------------------------------------


def test_switch_is_relative_and_replaces(tmp_path: Path) -> None:
    for n in (0, 1):
        make_usable(tmp_path, gid(n))
    switch_current(tmp_path, gid(0))
    assert os.readlink(tmp_path / "atual") == gid(0)
    switch_current(tmp_path, gid(1))
    assert current_id(tmp_path) == gid(1)
    assert resolve_current(tmp_path).id == gid(1)
    assert not [p for p in tmp_path.iterdir() if p.name.startswith(".atual.")]


def test_before_rename_runs_before_the_link_changes(tmp_path: Path) -> None:
    for n in (0, 1):
        make_usable(tmp_path, gid(n))
    switch_current(tmp_path, gid(0))
    seen: list[str | None] = []
    switch_current(
        tmp_path, gid(1), before_rename=lambda: seen.append(current_id(tmp_path))
    )
    assert seen == [gid(0)]


def test_failure_before_rename_keeps_the_old_link(tmp_path: Path) -> None:
    for n in (0, 1):
        make_usable(tmp_path, gid(n))
    switch_current(tmp_path, gid(0))

    def boom() -> None:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        switch_current(tmp_path, gid(1), before_rename=boom)
    assert current_id(tmp_path) == gid(0)
    assert not [p for p in tmp_path.iterdir() if p.name.startswith(".atual.")]


READER = textwrap.dedent(
    """
    import json, os, sys
    from pathlib import Path
    from quantilica.runner.generations.current import resolve_current
    base = Path(sys.argv[1])
    Path(sys.argv[2]).write_text("pronto")
    failures = []
    for _ in range(3000):
        try:
            resolve_current(base)
        except Exception as exc:
            failures.append(repr(exc))
    print(json.dumps(failures))
    """
)


def test_300_swaps_against_3000_reads_never_fail(tmp_path: Path) -> None:
    base = tmp_path / "geracoes"
    base.mkdir()
    for n in (0, 1):
        make_usable(base, gid(n))
    switch_current(base, gid(0))
    ready = tmp_path / "pronto"
    reader = subprocess.Popen(
        [sys.executable, "-I", "-c", READER, str(base), str(ready)],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 120
        while not ready.exists():
            assert time.monotonic() < deadline, "o leitor não começou"
            time.sleep(0.01)
        for i in range(300):
            switch_current(base, gid(i % 2))
        out, _ = reader.communicate(timeout=300)
    finally:
        if reader.poll() is None:
            reader.kill()
            reader.wait()
    assert json.loads(out) == []


# --- histórico, pilha e volta ----------------------------------------------------------


def test_stack_follows_the_example_g1_g2_back_g3_back(tmp_path: Path) -> None:
    g1, g2, g3 = gid(1), gid(2), gid(3)
    for g in (g1, g2, g3):
        make_usable(tmp_path, g)
    promote(tmp_path, g1, T0)
    promote(tmp_path, g2, T0)
    assert history_stack(tmp_path) == [g1, g2]
    assert rollback(tmp_path, T0) == g1
    assert history_stack(tmp_path) == [g1]
    promote(tmp_path, g3, T0)
    assert history_stack(tmp_path) == [g1, g3]
    assert rollback_target(tmp_path) == g1
    assert rollback(tmp_path, T0) == g1
    assert current_id(tmp_path) == g1
    # a geração de onde saiu continua no disco
    assert (tmp_path / g3).exists() and (tmp_path / g2).exists()


def test_history_lines_have_the_documented_shape(tmp_path: Path) -> None:
    make_usable(tmp_path, gid(1))
    promote(tmp_path, gid(1), T0)
    line = (tmp_path / "historico").read_text().strip()
    assert line == f"2026-12-26T14:11:29Z promover {gid(1)} -"


def test_rollback_skips_an_unusable_item(tmp_path: Path) -> None:
    g1, g2, g3 = gid(1), gid(2), gid(3)
    for g in (g1, g2, g3):
        make_usable(tmp_path, g)
    for g in (g1, g2, g3):
        promote(tmp_path, g, T0)
    (tmp_path / g2 / CHECKED_NAME).unlink()
    assert rollback_target(tmp_path) == g1


def test_rollback_without_history_uses_the_newest_older_by_name(tmp_path: Path) -> None:
    g1, g2, g3 = gid(1), gid(2), gid(3)
    for g in (g1, g2, g3):
        make_usable(tmp_path, g)
    switch_current(tmp_path, g2)
    assert rollback_target(tmp_path) == g1


def test_rollback_when_the_stack_does_not_end_at_current(tmp_path: Path) -> None:
    g1, g2, g3 = gid(1), gid(2), gid(3)
    for g in (g1, g2, g3):
        make_usable(tmp_path, g)
    promote(tmp_path, g1, T0)
    promote(tmp_path, g2, T0)
    switch_current(tmp_path, g3)  # troca sem registro
    assert rollback_target(tmp_path) == g2


def test_no_target_is_exit_3(tmp_path: Path) -> None:
    make_usable(tmp_path, gid(1))
    promote(tmp_path, gid(1), T0)
    with pytest.raises(NoRollbackTarget) as info:
        rollback(tmp_path, T0)
    assert info.value.exit_code == 3
    assert current_id(tmp_path) == gid(1)


def test_garbage_history_lines_are_ignored(tmp_path: Path) -> None:
    make_usable(tmp_path, gid(1))
    (tmp_path / "historico").write_text(
        f"lixo\n2026-12-26T00:00:00Z promover nao-e-id -\n"
        f"2026-12-26T00:00:00Z promover {gid(1)} -\n"
    )
    assert history_stack(tmp_path) == [gid(1)]


# --- retenção ------------------------------------------------------------------------------


def test_retention_keeps_three_newest_current_and_rollback_target(
    tmp_path: Path,
) -> None:
    ids = [gid(n) for n in range(8)]
    for g in ids:
        make_usable(tmp_path, g)
    # em uso é antiga; a volta leva à anterior a ela na pilha
    promote(tmp_path, ids[0], T0)
    promote(tmp_path, ids[1], T0)
    promote(tmp_path, ids[2], T0)
    result = apply_retention(tmp_path, proc=tmp_path / "sem-proc")
    assert set(usable_generations(tmp_path)) == {ids[1], ids[2], *ids[-3:]}
    assert set(result.removed) == {ids[0], ids[3], ids[4]}


def test_retention_ignores_unusable_and_never_removes_a_folder_without_json(
    tmp_path: Path,
) -> None:
    ids = [gid(n) for n in range(6)]
    for g in ids:
        make_usable(tmp_path, g)
    odd = tmp_path / gid(-5)
    odd.mkdir()
    (odd / "coisa").write_text("x")
    half = make_usable(tmp_path, gid(-4))
    (half / CHECKED_NAME).unlink()
    switch_current(tmp_path, ids[-1])
    apply_retention(tmp_path, proc=tmp_path / "sem-proc")
    assert (odd / "coisa").exists()
    assert half.exists()
    assert usable_generations(tmp_path) == ids[-3:]


def test_retention_spares_a_generation_a_live_process_uses(tmp_path: Path) -> None:
    ids = [gid(n) for n in range(6)]
    for g in ids:
        make_usable(tmp_path, g)
    switch_current(tmp_path, ids[-1])
    proc = tmp_path / "proc"
    (proc / "123").mkdir(parents=True)
    exe = tmp_path / ids[0] / "venv" / "bin" / "quantilica"
    (proc / "123" / "cmdline").write_bytes(f"{exe}\0runner\0run\0".encode())
    (proc / "self").mkdir()
    result = apply_retention(tmp_path, proc=proc)
    assert (tmp_path / ids[0]).exists()
    assert result.busy == (ids[0],)
    assert not (tmp_path / ids[1]).exists()


def test_a_real_process_holding_a_generation_in_its_command_line(
    tmp_path: Path,
) -> None:
    ids = [gid(n) for n in range(6)]
    for g in ids:
        make_usable(tmp_path, g)
    switch_current(tmp_path, ids[-1])
    arg = str(tmp_path / ids[0] / "venv" / "bin" / "quantilica")
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(120)", arg]
    )
    try:
        assert generations_in_use(tmp_path, ids) == {ids[0]}
        apply_retention(tmp_path)
        assert (tmp_path / ids[0]).exists()
    finally:
        child.kill()
        child.wait()
    assert generations_in_use(tmp_path, ids) == set()
    apply_retention(tmp_path)
    assert not (tmp_path / ids[0]).exists()


def test_retention_removes_read_only_trees(tmp_path: Path) -> None:
    ids = [gid(n) for n in range(5)]
    for g in ids:
        make_usable(tmp_path, g)
    switch_current(tmp_path, ids[-1])
    old = tmp_path / ids[0]
    for path in old.rglob("*"):
        if path.is_file():
            path.chmod(0o555 if path.parent.name == "bin" else 0o444)
    (old / "venv" / "bin").chmod(0o555)
    apply_retention(tmp_path, proc=tmp_path / "sem-proc")
    assert not old.exists()


def test_a_removal_interrupted_midway_is_finished_by_the_next_sweep(
    tmp_path: Path,
) -> None:
    # sobra o que um apagamento interrompido deixa: sem venv/bin, com marcas de selo
    left = tmp_path / f"{layout.DISCARD_PREFIX}{gid(1)}"
    left.mkdir()
    (left / "geracao.json").write_text("{}")
    (left / CHECKED_NAME).write_text("")
    assert layout.list_generations(tmp_path) == []
    sweep_dead_mountings(tmp_path)
    assert not left.exists()


# --- varredura de montagens mortas ----------------------------------------------------------


def test_sweep_removes_only_a_dead_mounting(tmp_path: Path) -> None:
    dead = mount_dead(tmp_path, gid(1))
    assert sweep_dead_mountings(tmp_path) == [gid(1)]
    assert not dead.exists()


def test_sweep_keeps_a_live_owner(tmp_path: Path) -> None:
    new = begin_generation(tmp_path, gid(1))
    assert sweep_dead_mountings(tmp_path) == []
    assert new.path.exists()


def test_sweep_treats_another_starttime_as_dead(tmp_path: Path) -> None:
    starttime = process_starttime(os.getpid())
    assert starttime is not None
    folder = mount_dead(tmp_path, gid(1), (os.getpid(), starttime + 1))
    assert sweep_dead_mountings(tmp_path) == [gid(1)]
    assert not folder.exists()


def test_sweep_keeps_sealed_current_cited_and_markerless_folders(
    tmp_path: Path,
) -> None:
    sealed = mount_dead(tmp_path, gid(1))
    (sealed / CHECKED_NAME).write_text("")
    cited = mount_dead(tmp_path, gid(2))
    (tmp_path / "historico").write_text(f"2026-12-26T00:00:00Z promover {gid(2)} -\n")
    current = mount_dead(tmp_path, gid(3))
    switch_current(tmp_path, gid(3))
    plain = tmp_path / gid(4)
    plain.mkdir()
    (plain / "geracao.json").write_text("{}")
    empty = tmp_path / gid(5)
    empty.mkdir()
    corrupt = mount_dead(tmp_path, gid(6))
    (corrupt / MOUNTING_NAME).write_text("não é json")
    foreign = tmp_path / "nao-e-geracao"
    foreign.mkdir()
    (foreign / MOUNTING_NAME).write_text("{}")
    assert sweep_dead_mountings(tmp_path) == []
    for folder in (sealed, cited, current, plain, empty, corrupt, foreign):
        assert folder.exists()


def test_sweep_removes_a_mounting_that_already_had_its_json(tmp_path: Path) -> None:
    folder = mount_dead(tmp_path, gid(1))
    (folder / "geracao.json").write_text("{}")
    assert sweep_dead_mountings(tmp_path) == [gid(1)]


# --- trava de quem atualiza ---------------------------------------------------------------------


def test_update_lock_is_exclusive(tmp_path: Path) -> None:
    with UpdateLock(tmp_path):
        with pytest.raises(UpdateLockBusy):
            UpdateLock(tmp_path).acquire()
    with layout.updating(tmp_path):
        pass
