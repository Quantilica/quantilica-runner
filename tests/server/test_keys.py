"""Chaves de host: formato, cadastro, chave local e autenticação."""

from __future__ import annotations

import hmac
import multiprocessing
import os
import sqlite3
import stat
from pathlib import Path

import pytest
from support import factories
from support.key_workers import ensure_together

from quantilica.runner.ledger import auth, db
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.errors import LedgerProblem
from quantilica.runner.ledger.keys import (
    HostKeyConflict,
    HostKeyError,
    HostKeys,
    ensure_local_key,
    format_key,
    hash_secret,
    parse_key,
)


@pytest.fixture
def keys(db_path: str, clock: ManualClock) -> HostKeys:
    return HostKeys(db_path, clock=clock)


def _problem(conn: sqlite3.Connection, headers: dict[str, str]) -> LedgerProblem:
    with pytest.raises(LedgerProblem) as info:
        auth.authenticate(conn, headers)
    return info.value


# --- formato -------------------------------------------------------------------


def test_format_and_parse_round_trip() -> None:
    text = format_key("0a1b2c3d", "abc_DEF-123")
    assert text == "qrk1.0a1b2c3d.abc_DEF-123"
    assert parse_key(text) == ("0a1b2c3d", "abc_DEF-123")


@pytest.mark.parametrize(
    "text",
    [
        "",
        "qrk1",
        "qrk1.0a1b2c3d",
        "qrk2.0a1b2c3d.segredo",
        "qrk1.0A1B2C3D.segredo",
        "qrk1.0a1b2c3.segredo",
        "qrk1.0a1b2c3d.",
        "qrk1.0a1b2c3d.com espaço",
        "qrk1.0a1b2c3d.a.b",
    ],
)
def test_parse_rejects_malformed_text(text: str) -> None:
    assert parse_key(text) is None


# --- cadastro ------------------------------------------------------------------


def test_create_returns_the_text_once_and_stores_only_the_hash(
    keys: HostKeys, conn: sqlite3.Connection
) -> None:
    text = keys.create("coletor", collect=("a",), convert=("b",), policy=True)
    parsed = parse_key(text)
    assert parsed is not None
    key_id, secret = parsed
    row = conn.execute(
        "SELECT name, secret_hash, policy, revoked_at FROM host_key WHERE id = ?",
        (key_id,),
    ).fetchone()
    assert row == ("coletor", hash_secret(secret), 1, None)
    info = keys.list()
    assert [(k.id, k.name, k.collect, k.convert) for k in info] == [
        (key_id, "coletor", ("a",), ("b",))
    ]
    assert not hasattr(info[0], "secret_hash")
    assert text not in repr(info)


def test_key_text_is_absent_from_db_and_wal(
    db_path: str, keys: HostKeys, conn: sqlite3.Connection
) -> None:
    text = keys.create("coletor", collect=("a",))
    secret = text.split(".")[2]
    # a conexão do fixture mantém o -wal vivo
    conn.execute("SELECT count(*) FROM host_key").fetchone()
    files = [db_path, db_path + "-wal"]
    assert Path(files[1]).exists()
    for name in files:
        data = Path(name).read_bytes()
        assert text.encode() not in data
        assert secret.encode() not in data
    assert hash_secret(secret).encode() in b"".join(Path(n).read_bytes() for n in files)


def test_create_rejects_duplicate_name_and_empty_name(keys: HostKeys) -> None:
    keys.create("coletor")
    with pytest.raises(HostKeyConflict):
        keys.create("coletor")
    with pytest.raises(HostKeyError):
        keys.create("")


def test_convert_owner_conflict_message_and_database_index(
    keys: HostKeys, conn: sqlite3.Connection
) -> None:
    keys.create("dona", convert=("fonte-x",))
    with pytest.raises(HostKeyConflict, match="dona") as info:
        keys.create("outra", convert=("fonte-x",))
    assert info.value.other_key == "dona"
    assert "outra" not in [k.name for k in keys.list()]
    # a restrição também é do banco, mesmo para quem escreve por fora
    other = factories.seed_key(conn, key_id="bbbb0002", name="por-fora")
    with pytest.raises(sqlite3.IntegrityError, match="host_key_source.source_id"):
        conn.execute(
            "INSERT INTO host_key_source (key_id, source_id, role, active)"
            " VALUES (?, 'fonte-x', 'convert', 1)",
            (other,),
        )


def test_collect_lists_may_overlap(keys: HostKeys) -> None:
    keys.create("um", collect=("a", "b"))
    keys.create("dois", collect=("b", "c"))
    assert {k.name: k.collect for k in keys.list()} == {
        "um": ("a", "b"),
        "dois": ("b", "c"),
    }


def test_set_sources_replaces_lists_and_checks_conversion(keys: HostKeys) -> None:
    first = parse_key(keys.create("um", collect=("a",), convert=("x",)))
    assert first is not None
    keys.create("dois")
    keys.set_sources(first[0], ("b",), ("y",))
    (one,) = [k for k in keys.list() if k.name == "um"]
    assert (one.collect, one.convert) == (("b",), ("y",))
    other = next(k for k in keys.list() if k.name == "dois")
    with pytest.raises(HostKeyConflict, match="um"):
        keys.set_sources(other.id, (), ("y",))
    with pytest.raises(HostKeyError):
        keys.set_sources("00000000", (), ())


def test_revoke_frees_the_conversion_source(
    keys: HostKeys, conn: sqlite3.Connection, clock: ManualClock
) -> None:
    parsed = parse_key(keys.create("dona", collect=("a",), convert=("x",)))
    assert parsed is not None
    keys.revoke(parsed[0])
    assert conn.execute(
        "SELECT count(*) FROM host_key_source WHERE key_id = ? AND active = 1",
        (parsed[0],),
    ).fetchone() == (0,)
    revoked = conn.execute(
        "SELECT revoked_at FROM host_key WHERE id = ?", (parsed[0],)
    ).fetchone()[0]
    assert revoked is not None and len(revoked) == 27
    keys.create("nova", convert=("x",))  # libera a fonte
    keys.revoke(parsed[0])  # repetir é inofensivo
    with pytest.raises(HostKeyError):
        keys.revoke("00000000")
    with pytest.raises(HostKeyError, match="revogada"):
        keys.set_sources(parsed[0], (), ())


# --- verificação ---------------------------------------------------------------


def test_authenticate_returns_caller_with_active_lists(
    keys: HostKeys, conn: sqlite3.Connection
) -> None:
    text = keys.create("coletor", collect=("a", "b"), convert=("c",), policy=True)
    caller = auth.authenticate(conn, {"Authorization": f"Bearer {text}"})
    assert caller.name == "coletor"
    assert caller.policy is True
    assert caller.collect == {"a", "b"}
    assert caller.convert == {"c"}
    again = auth.authenticate(conn, {"authorization": f"bearer {text}"})
    assert again == caller


def test_authenticate_compares_in_constant_time(
    keys: HostKeys, conn: sqlite3.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = keys.create("coletor")
    calls: list[tuple[str, str]] = []
    real = hmac.compare_digest

    def spy(a, b):
        calls.append((a, b))
        return real(a, b)

    monkeypatch.setattr(auth.hmac, "compare_digest", spy)
    auth.authenticate(conn, {"Authorization": f"Bearer {text}"})
    assert len(calls) == 1
    # id desconhecido e malformada também comparam, contra o hash de mentira
    _problem(conn, {"Authorization": "Bearer qrk1.deadbeef.segredo"})
    _problem(conn, {"Authorization": "Bearer lixo"})
    assert len(calls) == 3
    assert calls[1][1] == calls[2][1] == auth._DUMMY_HASH


def test_missing_credential_is_401(keys: HostKeys, conn: sqlite3.Connection) -> None:
    keys.create("coletor")
    for headers in ({}, {"Authorization": ""}, {"X-API-Key": "qualquer"}):
        problem = _problem(conn, headers)
        assert problem.status == 401
        assert problem.type == "unauthorized"
        assert problem.headers["WWW-Authenticate"] == "Bearer"


def test_all_bad_credentials_give_the_same_403(
    keys: HostKeys, conn: sqlite3.Connection
) -> None:
    good = keys.create("ativa")
    key_id = parse_key(good)[0]  # type: ignore[index]
    revoked = keys.create("revogada")
    keys.revoke(parse_key(revoked)[0])  # type: ignore[index]
    wrong_secret = format_key(key_id, "segredo-errado")
    bad = {
        "malformada": "Bearer isto-nao-e-chave",
        "esquema": f"Basic {good}",
        "desconhecida": "Bearer qrk1.deadbeef.segredo",
        "errada": f"Bearer {wrong_secret}",
        "revogada": f"Bearer {revoked}",
    }
    bodies = {}
    for label, value in bad.items():
        problem = _problem(conn, {"Authorization": value})
        assert problem.status == 403, label
        bodies[label] = problem.body("/x")
    assert len({str(body) for body in bodies.values()}) == 1


def test_no_keys_registered_is_503_not_configured(conn: sqlite3.Connection) -> None:
    problem = _problem(conn, {"Authorization": "Bearer qrk1.deadbeef.segredo"})
    assert problem.status == 503
    assert problem.type == "admin-api-not-configured"
    assert _problem(conn, {}).status == 503


def test_authenticate_accepts_keys_made_by_seed_key(
    conn: sqlite3.Connection,
) -> None:
    factories.seed_key(conn, key_id="aaaa0001", secret="segredo-de-teste")
    text = format_key("aaaa0001", "segredo-de-teste")
    assert auth.authenticate(conn, {"Authorization": f"Bearer {text}"}).name == (
        "host-teste"
    )


# --- chave local ---------------------------------------------------------------


def _mode(path: Path) -> int:
    return stat.S_IMODE(os.stat(path).st_mode)


def test_ensure_local_key_creates_file_0600_in_dir_0700(
    tmp_path: Path, keys: HostKeys, conn: sqlite3.Connection
) -> None:
    key_file = tmp_path / "config" / "runner" / "ledger.key"
    text = ensure_local_key(
        keys, key_file, "host-local", collect=("a",), convert=("b",)
    )
    assert _mode(key_file) == 0o600
    assert _mode(key_file.parent) == 0o700
    assert key_file.read_text().strip() == text
    parsed = parse_key(text)
    assert parsed is not None
    row = conn.execute(
        "SELECT name, secret_hash, policy FROM host_key WHERE id = ?", (parsed[0],)
    ).fetchone()
    assert row == ("host-local", hash_secret(parsed[1]), 1)
    caller = auth.authenticate(conn, {"Authorization": f"Bearer {text}"})
    assert caller.collect == {"a"} and caller.convert == {"b"}
    assert [p.name for p in key_file.parent.iterdir()] == ["ledger.key"]


def test_ensure_local_key_is_idempotent(tmp_path: Path, keys: HostKeys) -> None:
    key_file = tmp_path / "k" / "ledger.key"
    first = ensure_local_key(keys, key_file, "host-local", collect=("a",))
    second = ensure_local_key(keys, key_file, "host-local", collect=("a",))
    assert first == second
    assert len(keys.list()) == 1
    ensure_local_key(keys, key_file, "host-local", collect=("a", "z"))
    assert keys.list()[0].collect == ("a", "z")


def test_ensure_local_key_recovers_file_without_database_row(
    tmp_path: Path, keys: HostKeys, conn: sqlite3.Connection
) -> None:
    key_file = tmp_path / "k" / "ledger.key"
    key_file.parent.mkdir(mode=0o700)
    text = format_key("0a0a0a0a", "segredo-ja-gravado")
    fd = os.open(key_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(text + "\n")
    assert ensure_local_key(keys, key_file, "host-local") == text
    assert conn.execute("SELECT id, secret_hash FROM host_key").fetchall() == [
        ("0a0a0a0a", hash_secret("segredo-ja-gravado"))
    ]


def test_ensure_local_key_never_regenerates_a_revoked_key(
    tmp_path: Path, keys: HostKeys
) -> None:
    key_file = tmp_path / "k" / "ledger.key"
    text = ensure_local_key(keys, key_file, "host-local")
    keys.revoke(parse_key(text)[0])  # type: ignore[index]
    with pytest.raises(HostKeyError, match="rotação explícita"):
        ensure_local_key(keys, key_file, "host-local")
    assert key_file.read_text().strip() == text


def test_ensure_local_key_refuses_another_active_secret(
    tmp_path: Path, keys: HostKeys
) -> None:
    keys.create("host-local")  # o banco já tem outra chave com o nome
    key_file = tmp_path / "k" / "ledger.key"
    with pytest.raises(HostKeyError, match="rotação explícita"):
        ensure_local_key(keys, key_file, "host-local")


def test_ensure_local_key_refuses_unsafe_files(tmp_path: Path, keys: HostKeys) -> None:
    folder = tmp_path / "k"
    folder.mkdir(mode=0o700)
    key_file = folder / "ledger.key"
    text = ensure_local_key(keys, key_file, "host-local")
    os.chmod(key_file, 0o640)
    with pytest.raises(HostKeyError, match="permissões"):
        ensure_local_key(keys, key_file, "host-local")
    os.chmod(key_file, 0o600)
    link = folder / "link.key"
    link.symlink_to(key_file)
    with pytest.raises(HostKeyError, match="link simbólico"):
        ensure_local_key(keys, link, "host-local")
    junk = folder / "lixo.key"
    fd = os.open(junk, os.O_WRONLY | os.O_CREAT, 0o600)
    os.write(fd, b"nao e chave\n")
    os.close(fd)
    with pytest.raises(HostKeyError, match="formato"):
        ensure_local_key(keys, junk, "outro")
    assert key_file.read_text().strip() == text


def test_two_processes_ensure_local_key_together_20_times(tmp_path: Path) -> None:
    rounds = []
    for i in range(20):
        path = str(tmp_path / f"r{i}.db")
        db.open_ledger(path)
        rounds.append((path, str(tmp_path / f"cfg{i}" / "ledger.key")))
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    queue = ctx.Queue()
    procs = [
        ctx.Process(target=ensure_together, args=(rounds, barrier, queue))
        for _ in range(2)
    ]
    for proc in procs:
        proc.start()
    results = [queue.get(timeout=120) for _ in procs]
    for proc in procs:
        proc.join(timeout=60)
        assert proc.exitcode == 0
    for i, (path, key_file) in enumerate(rounds):
        outcomes = [r[i] for r in results]
        assert all(kind == "ok" for kind, _ in outcomes), outcomes
        assert outcomes[0][1] == outcomes[1][1]
        file_text = Path(key_file).read_text().strip()
        assert outcomes[0][1] == file_text
        parsed = parse_key(file_text)
        assert parsed is not None
        raw = sqlite3.connect(path)
        try:
            rows = raw.execute("SELECT id, secret_hash FROM host_key").fetchall()
        finally:
            raw.close()
        assert rows == [(parsed[0], hash_secret(parsed[1]))]
        assert [p.name for p in Path(key_file).parent.iterdir()] == ["ledger.key"]


def test_ensure_local_key_syncs_the_policy_flag(tmp_path: Path, keys: HostKeys) -> None:
    key_file = tmp_path / "k" / "ledger.key"
    ensure_local_key(keys, key_file, "host-local", policy=True)
    assert keys.list()[0].policy is True
    ensure_local_key(keys, key_file, "host-local", policy=False)
    assert keys.list()[0].policy is False
    ensure_local_key(keys, key_file, "host-local", policy=True)
    assert keys.list()[0].policy is True
