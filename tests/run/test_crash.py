"""Queda de verdade: o processo da rodada morre por SIGKILL e a rodada é retomada."""

from __future__ import annotations

import json
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

from support.fake_collection import FakeCollection
from support.round_world import GENERATION_ID, make_world

from quantilica.runner.locks import SourceLock

RUN_IN_CHILD = Path(__file__).resolve().parent.parent / "support" / "run_in_child.py"
PATIENCE = 120


def kill_a_round(tmp_path: Path, *, crash_after: str) -> Path:
    """Roda uma rodada num filho criado aqui e a mata no ponto pedido."""
    journal = tmp_path / "chamadas-do-filho.txt"
    spec = tmp_path / "spec.json"
    spec.write_text(
        json.dumps(
            {
                "target": "support.round_world:run_in_child",
                "collection": {"crash_after": crash_after, "journal": str(journal)},
                "args": {"base": str(tmp_path)},
            }
        ),
        encoding="utf-8",
    )
    done = subprocess.run(
        [sys.executable, str(RUN_IN_CHILD), str(spec)],
        capture_output=True,
        timeout=PATIENCE,
        check=False,
    )
    assert done.returncode == -signal.SIGKILL, done.stderr.decode()
    return journal


def test_killed_round_resumes(tmp_path: Path) -> None:
    journal = kill_a_round(tmp_path, crash_after="register")
    assert journal.read_text(encoding="utf-8").split() == [
        "check", "plan", "sync", "register",
    ]  # fmt: skip

    w = make_world(tmp_path, collection=FakeCollection())
    left = w.active()
    assert left is not None
    assert left["estado"] == "executando"
    assert left["etapas"]["coleta"]["estado"] == "ok"
    assert left["etapas"]["registro"]["estado"] == "executando"
    assert left["geracao"] == GENERATION_ID

    # o kernel soltou a trava junto com o processo
    held = SourceLock(w.folders, "rtn").acquire()
    assert not hasattr(held, "reason")
    held.release()  # type: ignore[union-attr]

    assert w.run() == 0
    fake = w.services.collection
    assert isinstance(fake, FakeCollection)
    assert fake.calls == ["register"]  # sem check, plan nem sync
    summary = w.last_summary()
    assert summary["retomada"] is True
    assert summary["run_uid"] == left["run_uid"]
    assert summary["tentativa"] == 2
    assert summary["resultado"] == "ok"
    assert w.active() is None


def test_killed_during_collection_redoes_the_collection(tmp_path: Path) -> None:
    kill_a_round(tmp_path, crash_after="sync")
    w = make_world(tmp_path, collection=FakeCollection())
    left: Any = w.active()
    assert left["etapas"]["coleta"]["estado"] == "executando"
    assert w.run() == 0
    fake = w.services.collection
    assert isinstance(fake, FakeCollection)
    assert fake.calls == ["check", "plan", "sync", "register"]
    assert w.last_summary()["retomada"] is True


def test_a_round_killed_twice_gives_up_after_three_attempts(tmp_path: Path) -> None:
    kill_a_round(tmp_path, crash_after="sync")
    first = make_world(tmp_path, collection=FakeCollection()).active()
    assert first is not None and first["tentativa"] == 1
    kill_a_round(tmp_path, crash_after="sync")
    second = make_world(tmp_path, collection=FakeCollection()).active()
    assert second is not None and second["tentativa"] == 2
    kill_a_round(tmp_path, crash_after="sync")
    third = make_world(tmp_path, collection=FakeCollection()).active()
    assert third is not None and third["tentativa"] == 3
    w = make_world(tmp_path, collection=FakeCollection())
    assert w.run() == 0
    summaries = {s["run_uid"]: s for s in w.summaries()}
    assert summaries[first["run_uid"]]["resultado"] == "interrompida"
    assert summaries[first["run_uid"]]["tentativa"] == 3
    (fresh,) = [s for s in summaries.values() if s["run_uid"] != first["run_uid"]]
    assert fresh["retomada"] is False and fresh["tentativa"] == 1
