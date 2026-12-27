"""``update --voltar``: pilha do histórico, recusas e o esquema do ledger."""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path

import pytest
from test_update import LOCK_A, LOCK_B, LOCK_C, Rig, contract, hold_round_lock

from quantilica.runner.build import BuildState, load_rebuild_request, write_json_atomic
from quantilica.runner.contract_diff import ContractSnapshot
from quantilica.runner.generations.current import read_current
from quantilica.runner.generations.layout import UpdateLock
from quantilica.runner.generations.update import ledger_user_version
from quantilica.runner.ledger import schema


@pytest.fixture
def rig(tmp_path: Path) -> Rig:
    return Rig(tmp_path)


def back(rig: Rig, **options: object) -> tuple[int, str, str | None]:
    outcome = rig.update(None, rollback=True, **options)
    return outcome.exit_code, outcome.message, outcome.generation


def test_two_updates_and_back_points_to_the_first(rig: Rig) -> None:
    first = rig.update(LOCK_A).generation
    second = rig.update(LOCK_B).generation
    code, message, target = back(rig)
    assert code == 0 and target == first and rig.current() == first
    assert str(second) in message
    assert rig.history().splitlines()[-1].split()[1:] == ["voltar", first, second]


def test_rollback_does_not_remove_the_generation_it_leaves(rig: Rig) -> None:
    rig.update(LOCK_A)
    second = rig.update(LOCK_B).generation
    back(rig)
    assert second in rig.generations()
    assert (rig.folders.geracoes / str(second) / "geracao.json").is_file()


def test_third_update_then_back_goes_to_the_second(rig: Rig) -> None:
    rig.update(LOCK_A)
    second = rig.update(LOCK_B).generation
    rig.update(LOCK_C)
    code, _, target = back(rig)
    assert code == 0 and target == second and rig.current() == second


def test_the_stack_example_g1_g2_back_g3_back_goes_to_g1(rig: Rig) -> None:
    g1 = rig.update(LOCK_A).generation
    rig.update(LOCK_B)
    back(rig)
    g3 = rig.update(LOCK_C).generation
    assert rig.current() == g3
    code, _, target = back(rig)
    assert code == 0 and target == g1


def test_without_a_previous_generation_exit_is_3(rig: Rig) -> None:
    assert back(rig)[0] == 3
    rig.update(LOCK_A)
    code, message, _ = back(rig)
    assert code == 3 and "não há geração anterior" in message
    assert len(rig.generations()) == 1


def test_rollback_is_refused_with_a_round_running(rig: Rig) -> None:
    rig.update(LOCK_A)
    rig.update(LOCK_B)
    before = (rig.current(), rig.history())
    fd = hold_round_lock(rig.folders)
    try:
        code, _, _ = back(rig)
    finally:
        os.close(fd)
    assert code == 75 and (rig.current(), rig.history()) == before


def test_rollback_with_another_update_running_is_75(rig: Rig) -> None:
    rig.update(LOCK_A)
    rig.update(LOCK_B)
    with UpdateLock(rig.folders.geracoes):
        assert back(rig)[0] == 75


def set_user_version(path: Path, version: int) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute(f"PRAGMA user_version={version}")
        conn.commit()
    finally:
        conn.close()


def ledger_with_copy(rig: Rig, version: int) -> Path:
    rig.folders.ledger.mkdir(parents=True, exist_ok=True)
    path = rig.folders.ledger_db
    set_user_version(path, version)
    copies = rig.folders.ledger_copies
    copies.mkdir(parents=True, exist_ok=True)
    (copies / "ledger-20261226T120000.db").write_bytes(b"")
    (copies / "ledger-20261227T080000.db").write_bytes(b"")
    (copies / "outra.db").write_bytes(b"")
    return path


def test_newer_ledger_schema_than_the_destination_is_refused(rig: Rig) -> None:
    rig.schema = 3
    rig.update(LOCK_A)
    rig.schema = 4
    second = rig.update(LOCK_B).generation
    ledger_with_copy(rig, 4)
    code, message, _ = back(rig)
    assert code == 1 and rig.current() == second
    assert "esquema 3" in message and "está no 4" in message
    assert "ledger-20261227T080000.db" in message
    assert "outra.db" not in message


def test_ledger_at_the_destination_schema_allows_the_rollback(rig: Rig) -> None:
    rig.schema = 3
    first = rig.update(LOCK_A).generation
    rig.schema = 4
    rig.update(LOCK_B)
    ledger_with_copy(rig, 3)
    code, _, target = back(rig)
    assert code == 0 and target == first


def test_unknown_schema_or_missing_ledger_does_not_block(rig: Rig) -> None:
    first = rig.update(LOCK_A).generation  # ledger_schema desconhecido
    rig.update(LOCK_B)
    ledger_with_copy(rig, 99)
    code, _, target = back(rig)
    assert code == 0 and target == first
    assert read_current(rig.folders.geracoes).id == first


def test_refusal_without_a_copy_says_so(rig: Rig) -> None:
    rig.schema = 1
    rig.update(LOCK_A)
    rig.schema = 2
    rig.update(LOCK_B)
    rig.folders.ledger.mkdir(parents=True)
    set_user_version(rig.folders.ledger_db, 2)
    code, message, _ = back(rig)
    assert code == 1 and "não há cópia" in message


def test_update_then_back_with_a_real_migrated_ledger(rig: Rig) -> None:
    """Da cópia feita pela atualização ao esquema que a volta confere."""
    from quantilica.runner.ledger import db

    rig.schema = schema.SCHEMA_VERSION - 1
    rig.update(LOCK_A)
    rig.folders.ledger.mkdir(parents=True, exist_ok=True)
    db.open_ledger(str(rig.folders.ledger_db))
    assert ledger_user_version(rig.folders.ledger_db) == schema.SCHEMA_VERSION
    rig.schema = schema.SCHEMA_VERSION
    rig.update(LOCK_B)
    assert len(rig.backups) == 1
    code, message, _ = back(rig)
    assert code == 1 and "esquema" in message


def test_ledger_user_version_reads_without_creating_anything(tmp_path: Path) -> None:
    assert ledger_user_version(tmp_path / "nada.db") is None
    (tmp_path / "torto.db").write_bytes(b"isto nao e sqlite" * 100)
    assert ledger_user_version(tmp_path / "torto.db") is None
    assert sorted(p.name for p in tmp_path.iterdir()) == ["torto.db"]


def test_back_after_a_rebuild_asks_confirmation_and_records_it(rig: Rig) -> None:
    rig.contracts = contract(1, ds1=1)
    first = rig.update(LOCK_A).generation
    rig.contracts = contract(2, ds1=1)
    rig.update(LOCK_B, yes=True)
    # a rodada reconstruiu no contrato 2
    state = BuildState(
        assinatura="s", pendentes=0, snapshot=ContractSnapshot(2, {"ds1": 1}, 1)
    )
    write_json_atomic(rig.folders.build_state("fk"), state.to_json())
    rig.contracts = contract(1, ds1=1)
    current = rig.current()
    refused = rig.update(None, rollback=True)
    assert refused.exit_code == 20 and rig.current() == current
    assert "contrato 2 -> 1" in "\n".join(rig.out)
    outcome = rig.update(None, rollback=True, yes=True)
    assert outcome.exit_code == 0 and rig.current() == first
    request = load_rebuild_request(rig.folders, "fk")
    assert request is not None and request.autorizada
