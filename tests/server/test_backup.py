"""Cópia de segurança: nome, conferência, rotação, consistência sob gravação."""

from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime
from pathlib import Path

import pytest
from support import synthetic
from support.api import Api

from quantilica.runner.ledger import backup, clock, db
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys


def _seed(db_path: str, rows: int = 20) -> None:
    conn = db.connect(db_path)
    try:
        with db.write(conn):
            for n in range(rows):
                _insert(conn, n)
    finally:
        conn.close()


def _insert(conn: sqlite3.Connection, n: int) -> None:
    digest = f"{n:064x}"
    stamp = clock.to_db(synthetic.BASE)
    conn.execute(
        "INSERT INTO artifact (sha256, size_bytes, first_seen_at, last_seen_at)"
        " VALUES (?, 1, ?, ?)",
        (digest, stamp, stamp),
    )
    conn.execute(
        "INSERT INTO file_version (event_id, observed_at, sha256, source_id,"
        " original_path, created_at) VALUES (?, ?, ?, 'fonte', ?, ?)",
        (f"00000000-0000-4000-8000-{n:012d}", stamp, digest, f"p/{n}.csv", stamp),
    )


def _count(path: Path, table: str = "file_version") -> int:
    conn = sqlite3.connect(path)
    try:
        return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]  # noqa: S608
    finally:
        conn.close()


def test_backup_names_the_copy_by_the_utc_time_and_checks_it(
    db_path: str, tmp_path: Path
) -> None:
    _seed(db_path, 20)
    when = ManualClock(datetime(2026, 3, 4, 5, 6, 7, tzinfo=UTC))
    target = backup.backup(db_path, tmp_path / "copias", clock=when)
    assert target.name == "ledger-20260304T050607.db"
    assert [p.name for p in (tmp_path / "copias").iterdir()] == [target.name]
    assert _count(target) == 20 and _count(target, "artifact") == 20
    check = sqlite3.connect(target)
    try:
        assert check.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        assert check.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
    finally:
        check.close()


def test_a_copy_is_a_ledger_that_the_server_can_open(
    db_path: str, tmp_path: Path
) -> None:
    _seed(db_path, 5)
    target = backup.backup(db_path, tmp_path / "copias")
    restored = str(tmp_path / "restaurado.db")
    target.rename(restored)
    db.open_ledger(restored)
    key = HostKeys(restored).create("h", collect=["fonte"])
    reply = Api(LedgerServer(restored), key).get("/sources/fonte/plan")
    assert reply.status == 200 and reply.json["count"] == 5


def test_rotation_keeps_the_newest_copies(db_path: str, tmp_path: Path) -> None:
    _seed(db_path, 3)
    when = ManualClock(datetime(2026, 1, 1, tzinfo=UTC))
    folder = tmp_path / "copias"
    made = []
    for _ in range(5):
        made.append(backup.backup(db_path, folder, keep=3, clock=when).name)
        when.advance(seconds=1)
    assert sorted(p.name for p in folder.iterdir()) == sorted(made[-3:])
    assert [p.name for p in backup.copies(folder)] == sorted(made[-3:])


def test_rotation_leaves_foreign_files_alone(db_path: str, tmp_path: Path) -> None:
    folder = tmp_path / "copias"
    folder.mkdir()
    (folder / "notas.txt").write_text("minhas notas")
    (folder / "ledger-antigo.db").write_text("não segue o padrão")
    backup.backup(db_path, folder, keep=1)
    assert (folder / "notas.txt").exists() and (folder / "ledger-antigo.db").exists()


def test_keep_must_be_positive(db_path: str, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="keep"):
        backup.backup(db_path, tmp_path / "copias", keep=0)


def test_a_failure_leaves_no_temporary_and_keeps_the_old_copies(
    db_path: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "copias"
    when = ManualClock(datetime(2026, 1, 1, tzinfo=UTC))
    first = backup.backup(db_path, folder, keep=1, clock=when)
    when.advance(seconds=5)

    def broken(*args: object) -> None:
        raise OSError("disco falhou")

    monkeypatch.setattr(backup.os, "replace", broken)
    with pytest.raises(OSError, match="disco falhou"):
        backup.backup(db_path, folder, keep=1, clock=when)
    assert [p.name for p in folder.iterdir()] == [first.name]


def test_a_copy_that_fails_the_check_is_not_published(
    db_path: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = sqlite3.connect

    class Bad(sqlite3.Connection):
        """Conexão da cópia cuja conferência de integridade acusa dano."""

        def execute(self, sql: str, *args: object) -> sqlite3.Cursor:
            if sql == "PRAGMA quick_check":
                return super().execute("SELECT 'página 3 corrompida'")
            return super().execute(sql, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(
        backup.sqlite3, "connect", lambda *a, **k: real(*a, factory=Bad, **k)
    )
    folder = tmp_path / "copias"
    with pytest.raises(backup.BackupError, match="conferência"):
        backup.backup(db_path, folder)
    assert list(folder.iterdir()) == []


def test_every_copy_taken_under_writing_is_consistent(
    db_path: str, tmp_path: Path
) -> None:
    """Cada transação grava 10 artefatos e 10 versões; a cópia nunca fica no meio."""
    stop = threading.Event()
    errors: list[BaseException] = []

    def writer() -> None:
        conn = db.connect(db_path)
        n = 0
        try:
            while not stop.is_set():
                with db.write(conn):
                    for _ in range(10):
                        _insert(conn, n)
                        n += 1
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            conn.close()

    thread = threading.Thread(target=writer)
    thread.start()
    try:
        copies = []
        while len(copies) < 5:
            when = ManualClock(datetime(2026, 1, 1, tzinfo=UTC))
            when.advance(seconds=len(copies))
            copies.append(
                backup.backup(db_path, tmp_path / "copias", keep=5, clock=when)
            )
    finally:
        stop.set()
        thread.join(30)
    assert errors == []
    sizes = []
    for target in copies:
        versions, artifacts = _count(target), _count(target, "artifact")
        assert versions == artifacts and versions % 10 == 0
        sizes.append(versions)
    assert sizes == sorted(sizes)
    assert _count(Path(db_path)) >= sizes[-1]


def test_checkpoint_truncate_empties_an_idle_wal(db_path: str) -> None:
    conn = db.connect(db_path)
    try:
        conn.execute("PRAGMA wal_autocheckpoint=0")
        with db.write(conn):
            for n in range(50):
                _insert(conn, n)
    finally:
        conn.close()
    wal = Path(db_path + "-wal")
    busy, logged, done = backup.checkpoint_truncate(db_path)
    assert busy == 0 and logged == done
    assert not wal.exists() or wal.stat().st_size == 0
    assert _count(Path(db_path)) == 50


@pytest.mark.slow
@pytest.mark.parametrize(
    "limit", [db.JOURNAL_SIZE_LIMIT, -1], ids=["com-limite", "sem-limite"]
)
def test_journal_size_limit_lets_the_wal_shrink_after_a_burst(
    db_path: str, limit: int
) -> None:
    """Medida da pendência 2 da nota do SQLite: o WAL volta a encolher depois da rajada?

    Uma transação grande (cerca de 300 MiB) incha o WAL; depois do checkpoint, a
    gravação seguinte reaproveita o arquivo e, com o limite, o trunca até ele.
    """
    conn = db.connect(db_path)
    wal = Path(db_path + "-wal")
    try:
        conn.execute(f"PRAGMA journal_size_limit={limit}")
        blob = '{"x": "' + "a" * 1_000_000 + '"}'
        with db.write(conn):
            for n in range(300):
                _insert(conn, n)
                conn.execute(
                    "UPDATE file_version SET manifest = ? WHERE original_path = ?",
                    (blob, f"p/{n}.csv"),
                )
        peak = wal.stat().st_size
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        with db.write(conn):
            _insert(conn, 1000)
        after = wal.stat().st_size
    finally:
        conn.close()
    print(
        f"\nlimite {limit}: WAL {peak / 2**20:.0f} MiB depois da rajada, "
        f"{after / 2**20:.0f} MiB depois do checkpoint e de uma gravação"
    )
    assert peak > 200 * 2**20
    if limit > 0:
        assert after <= limit
    else:
        assert after > 200 * 2**20
