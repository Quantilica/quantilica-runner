"""``status``: estado por fonte, quem segura a rodada.lock, ledger, auditoria e delegação."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import stat
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from support.round_world import GENERATION_ID, make_cfg, make_generation
from typer.testing import CliRunner

from quantilica.runner import status as status_module
from quantilica.runner.build import (
    BuildState,
    RebuildRequest,
    write_json_atomic,
    write_rebuild_request,
)
from quantilica.runner.cli import app
from quantilica.runner.config import dump_config
from quantilica.runner.contract_diff import ContractSnapshot
from quantilica.runner.deposit import Deposit
from quantilica.runner.locks import process_starttime
from quantilica.runner.paths import Folders, ensure_folders
from quantilica.runner.status import StatusDeps, collect_status, render

runner = CliRunner()
NOW = 1_800_000_000.0


@dataclass
class Item:
    path: str
    sha256: str
    size_bytes: int | None


class FakeAccess:
    def __init__(self, items: dict[str, list[Item]]) -> None:
        self.items = items
        self.closed = False

    def current(self, source: str) -> Any:
        return type("Listing", (), {"items": tuple(self.items.get(source, []))})()

    def close(self) -> None:
        self.closed = True


def deps(**over: Any) -> StatusDeps:
    values: dict[str, Any] = {
        "now": lambda: NOW,
        "free": lambda _path: 5 * 2**30,
        "alive": lambda _pid, _start: False,
        "timers": lambda: {},
    }
    values.update(over)
    return StatusDeps(**values)


def setup(tmp_path: Path, **kw: Any) -> tuple[Any, Folders]:
    cfg = make_cfg(tmp_path, **kw)
    folders = Folders.from_config(cfg)
    ensure_folders(folders, list(cfg.fontes))
    return cfg, folders


def write_active(folders: Folders, estado: str, *, pid: int | None = None) -> None:
    pid = os.getpid() if pid is None else pid
    write_json_atomic(
        folders.active_round("rtn"),
        {
            "versao": 1,
            "run_uid": "uid-a",
            "fonte": "rtn",
            "geracao": None,
            "config_hash": "x",
            "papeis": ["coletar"],
            "tentativa": 1,
            "retomada_de": None,
            "iniciada_em": "2026-12-26T00:00:00Z",
            "pid": pid,
            "starttime": process_starttime(pid),
            "estado": estado,
            "etapas": {},
        },
    )


def write_summary(folders: Folders, uid: str, resultado: str, terminada: str) -> None:
    write_json_atomic(
        folders.summaries("rtn") / f"{uid}.json",
        {
            "run_uid": uid,
            "resultado": resultado,
            "exit_code": 0,
            "duracao_segundos": 125,
            "terminada_em": terminada,
        },
    )


# --- estado por fonte ------------------------------------------------------------------


def test_idle_source_without_history(tmp_path: Path) -> None:
    cfg, _ = setup(tmp_path)
    data = collect_status(cfg, None, with_generation=False, deps=deps())
    entry = data["fontes"]["rtn"]
    assert entry["estado"] == "ociosa"
    assert entry["ultima"] is None
    assert entry["papeis"] == ["coletar"]
    assert entry["ligada"] is True
    assert data["rodada_lock"] == {"rodadas": [], "troca_de_geracao": False}
    assert data["espaco"] == {"bruto": 5 * 2**30, "lake": 5 * 2**30}


def test_last_run_is_the_newest_summary(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    write_summary(folders, "old", "falhou", "2026-12-24T00:00:00Z")
    os.utime(folders.summaries("rtn") / "old.json", (1, 1))
    write_summary(folders, "new", "ok", "2026-12-25T00:00:00Z")
    data = collect_status(cfg, None, with_generation=False, deps=deps())
    last = data["fontes"]["rtn"]["ultima"]
    assert last["run_uid"] == "new"
    assert last["resultado"] == "ok"
    text = render(data)
    assert "última rodada: ok em 2026-12-25T00:00:00Z (2min05s)" in text


def test_running_round_lists_who_holds_the_round_lock(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    write_active(folders, "executando")
    data = collect_status(
        cfg, None, with_generation=False, deps=deps(alive=lambda _p, _s: True)
    )
    assert data["fontes"]["rtn"]["estado"] == "rodando"
    assert data["rodada_lock"]["rodadas"] == [
        {"fonte": "rtn", "pid": os.getpid(), "run_uid": "uid-a"}
    ]
    assert f"rodada.lock: rtn (pid {os.getpid()})" in render(data)


def test_queued_round(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    write_active(folders, "fila")
    data = collect_status(
        cfg, None, with_generation=False, deps=deps(alive=lambda _p, _s: True)
    )
    assert data["fontes"]["rtn"]["estado"] == "na fila"


def test_interrupted_round_is_shown_and_holds_no_lock(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    write_active(folders, "interrompida")
    data = collect_status(cfg, None, with_generation=False, deps=deps())
    assert data["fontes"]["rtn"]["estado"] == "interrompida"
    assert data["rodada_lock"]["rodadas"] == []


def test_stale_executing_state_of_a_dead_process_is_interrupted(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    write_active(folders, "executando", pid=2**22 + 12345)
    data = collect_status(cfg, None, with_generation=False, deps=deps())
    assert data["fontes"]["rtn"]["estado"] == "interrompida"


def test_pending_rebuild_is_shown(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path, roles=("coletar", "converter"))
    write_rebuild_request(
        folders,
        "rtn",
        RebuildRequest(
            pedida_em="2026-12-26T00:00:00Z",
            origem="contrato",
            contrato_antes={"conversor": 1},
            contrato_depois={"conversor": 2},
            autorizada=False,
        ),
    )
    data = collect_status(cfg, None, with_generation=True, deps=deps(ledger=None))
    assert data["fontes"]["rtn"]["estado"] == "reconstrução pendente"


def test_pending_rebuild_comes_from_the_build_state_and_the_generation(
    tmp_path: Path,
) -> None:
    cfg, folders = setup(tmp_path, roles=("coletar", "converter"))
    folder = make_generation(folders)
    declared = {"rtn": {"conversor": 1, "datasets": {}}}
    info = json.loads((folder / "geracao.json").read_text())
    info["contratos"] = declared
    (folder / "geracao.json").write_text(json.dumps(info), encoding="utf-8")
    state = BuildState(assinatura="s", pendentes=0, snapshot=ContractSnapshot(2, {}, 1))
    write_json_atomic(folders.build_state("rtn"), state.to_json())
    data = collect_status(cfg, None, with_generation=False, deps=deps())
    assert data["fontes"]["rtn"]["estado"] == "reconstrução pendente"
    state = BuildState(assinatura="s", pendentes=0, snapshot=ContractSnapshot(1, {}, 1))
    write_json_atomic(folders.build_state("rtn"), state.to_json())
    data = collect_status(cfg, None, with_generation=False, deps=deps())
    assert data["fontes"]["rtn"]["estado"] == "ociosa"


def test_next_timer_comes_from_systemctl_or_is_unknown(tmp_path: Path) -> None:
    cfg, _ = setup(tmp_path)
    known = collect_status(
        cfg,
        None,
        with_generation=False,
        deps=deps(timers=lambda: {"rtn": "2026-12-27T03:10:00Z"}),
    )
    assert known["fontes"]["rtn"]["proxima"] == "2026-12-27T03:10:00Z"
    unknown = collect_status(
        cfg, None, with_generation=False, deps=deps(timers=lambda: None)
    )
    assert unknown["fontes"]["rtn"]["proxima"] == "?"


def test_list_timers_parses_the_json_and_tolerates_absence() -> None:
    rows = [
        {"unit": "quantilica-runner@rtn.timer", "next": 1_800_000_000_000_000},
        {"unit": "quantilica-runner@sih.timer", "next": 0},
        {"unit": "outro.timer", "next": 1_800_000_000_000_000},
    ]

    def fake_run(command: list[str], **_: Any) -> Any:
        assert command[1:3] == ["--user", "list-timers"]
        return type("Done", (), {"stdout": json.dumps(rows), "returncode": 0})()

    found = status_module.list_timers(fake_run, lambda _name: "/usr/bin/systemctl")
    assert found == {"rtn": "2027-01-15T08:00:00Z"}
    assert status_module.list_timers(fake_run, lambda _name: None) is None

    def broken(command: list[str], **_: Any) -> Any:
        return type("Done", (), {"stdout": "não é json", "returncode": 0})()

    assert status_module.list_timers(broken, lambda _name: "/x") is None


def test_generation_swap_holds_the_round_lock_exclusively(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    fd = os.open(folders.round_lock, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        data = collect_status(cfg, None, with_generation=False, deps=deps())
    finally:
        os.close(fd)
    assert data["rodada_lock"]["troca_de_geracao"] is True
    assert "rodada.lock: troca de geração" in render(data)
    free = collect_status(cfg, None, with_generation=False, deps=deps())
    assert free["rodada_lock"]["troca_de_geracao"] is False
    assert "rodada.lock: livre" in render(free)


# --- build e ledger ---------------------------------------------------------------------


def test_build_shows_pending_and_is_omitted_without_generation(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path, roles=("coletar", "converter"))
    state = BuildState(
        assinatura="s",
        pendentes=4,
        snapshot=ContractSnapshot(2, {"d": 1}, 1),
        concluido_em="2026-12-25T10:00:00Z",
        arquivos=7,
    )
    write_json_atomic(folders.build_state("rtn"), state.to_json())
    full = collect_status(
        cfg, None, with_generation=True, deps=deps(ledger=lambda *_: FakeAccess({}))
    )
    assert full["fontes"]["rtn"]["build"]["pendentes"] == 4
    assert "último build: 2026-12-25T10:00:00Z (4 pendentes)" in render(full)
    partial = collect_status(cfg, None, with_generation=False, deps=deps())
    assert partial["fontes"]["rtn"]["build"] is None
    assert partial["ledger"] is None
    assert "ledger: omitido" in render(partial)
    assert "último build" not in render(partial)


def test_ledger_section_counts_the_current_versions(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    folders.ledger.mkdir(parents=True, exist_ok=True)
    folders.ledger_db.write_bytes(b"x" * 2048)
    access = FakeAccess(
        {"rtn": [Item("rtn/a", "a" * 64, 1), Item("rtn/b", "b" * 64, 2)]}
    )
    data = collect_status(
        cfg, None, with_generation=True, deps=deps(ledger=lambda *_: access)
    )
    assert data["ledger"] == {"existe": True, "bytes": 2048, "vigentes": {"rtn": 2}}
    assert access.closed
    assert "ledger: 2.0 KiB; vigentes: rtn 2" in render(data)


def test_missing_ledger_is_not_created(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)

    def boom(*_: Any) -> Any:
        raise AssertionError("não deve abrir")

    data = collect_status(cfg, None, with_generation=True, deps=deps(ledger=boom))
    assert data["ledger"] == {"existe": False}
    assert "ledger: ainda não criado" in render(data)
    assert not folders.ledger_db.exists()


def make_object(
    cfg: Any, folders: Folders, name: str, content: bytes
) -> tuple[str, str, int]:
    raw = folders.raw("rtn") / name
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_bytes(content)
    sha = hashlib.sha256(content).hexdigest()
    Deposit(folders.bruto, cfg.dados.recurso_deposito).store(raw, f"rtn/{name}", sha)
    return f"rtn/{name}", sha, len(content)


def test_audit_reports_size_and_orphans(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    folders.ledger.mkdir(parents=True, exist_ok=True)
    folders.ledger_db.write_bytes(b"x")
    known = make_object(cfg, folders, "a.csv", b"a,b\n1,2\n")
    make_object(cfg, folders, "b.csv", b"orfao-sem-versao")
    access = FakeAccess({"rtn": [Item(known[0], known[1], known[2])]})
    data = collect_status(
        cfg, None, with_generation=True, audit=True, deps=deps(ledger=lambda *_: access)
    )
    audit = data["auditoria"]["rtn"]
    assert audit["objetos"] == 2
    assert audit["orfaos"] == 1
    assert audit["orfaos_bytes"] == len(b"orfao-sem-versao")
    assert audit["bytes"] == len(b"a,b\n1,2\n") + len(b"orfao-sem-versao")
    assert audit["adulterados"] == 0
    assert "1 sem versão no ledger" in render(data)


def test_audit_uses_the_object_size_when_the_ledger_has_none(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    folders.ledger.mkdir(parents=True, exist_ok=True)
    folders.ledger_db.write_bytes(b"x")
    path, sha, _ = make_object(cfg, folders, "a.csv", b"conteudo")
    access = FakeAccess({"rtn": [Item(path, sha, None)]})
    data = collect_status(
        cfg, None, with_generation=True, audit=True, deps=deps(ledger=lambda *_: access)
    )
    assert data["auditoria"]["rtn"]["orfaos"] == 0
    assert data["auditoria"]["rtn"]["adulterados"] == 0


def test_audit_flags_a_tampered_object(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    folders.ledger.mkdir(parents=True, exist_ok=True)
    folders.ledger_db.write_bytes(b"x")
    path, sha, size = make_object(cfg, folders, "a.csv", b"conteudo")
    deposit = Deposit(folders.bruto, cfg.dados.recurso_deposito)
    objeto = deposit.object_path(path, sha)
    objeto.unlink()
    objeto.write_bytes(b"CONTEUDO")
    access = FakeAccess({"rtn": [Item(path, sha, size)]})
    data = collect_status(
        cfg, None, with_generation=True, audit=True, deps=deps(ledger=lambda *_: access)
    )
    assert data["auditoria"]["rtn"]["adulterados"] == 1


# --- o ledger real e o esquema ----------------------------------------------------------


def make_real_ledger(cfg: Any, folders: Folders) -> None:
    from quantilica.runner.ledgerapi import EmbeddedLedgerAccess

    EmbeddedLedgerAccess.open(cfg, folders).close()


def user_version(path: Path) -> int:
    with sqlite3.connect(path) as conn:
        return int(conn.execute("PRAGMA user_version").fetchone()[0])


def test_real_ledger_counts_zero_current_versions(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    make_real_ledger(cfg, folders)
    data = collect_status(
        cfg, None, with_generation=True, deps=deps(alive=lambda *_: False)
    )
    assert data["ledger"]["existe"] is True
    assert data["ledger"]["vigentes"] == {"rtn": 0}


def test_ledger_with_a_newer_schema_fails_with_exit_1_and_is_untouched(
    tmp_path: Path,
) -> None:
    from quantilica.runner.ledger.schema import SCHEMA_VERSION

    cfg, folders = setup(tmp_path)
    make_real_ledger(cfg, folders)
    with sqlite3.connect(folders.ledger_db) as conn:
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
    config = tmp_path / "runner.toml"
    config.write_text(dump_config(cfg), encoding="utf-8")
    before = folders.ledger_db.read_bytes()
    result = runner.invoke(app, ["status", "--sem-geracao", "--config", str(config)])
    assert result.exit_code == 1
    assert f"esquema {SCHEMA_VERSION + 1}" in result.output
    assert "quantilica runner update" in result.output
    assert user_version(folders.ledger_db) == SCHEMA_VERSION + 1
    assert folders.ledger_db.read_bytes() == before


# --- delegação à geração ----------------------------------------------------------------


def fake_executable(folders: Folders, tmp_path: Path, code: int = 0) -> Path:
    make_generation(folders)
    exe = folders.geracoes / GENERATION_ID / "venv" / "bin" / "quantilica"
    exe.parent.mkdir(parents=True, exist_ok=True)
    log = tmp_path / "chamada.json"
    exe.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        f"json.dump({{'argv': sys.argv[1:], 'env': dict(os.environ)}}, open({str(log)!r}, 'w'))\n"
        "print('saida da geracao')\n"
        f"sys.exit({code})\n",
        encoding="utf-8",
    )
    exe.chmod(exe.stat().st_mode | stat.S_IXUSR)
    return exe


def test_status_delegates_to_the_generation_and_keeps_the_database(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from quantilica.runner.ledger.schema import SCHEMA_VERSION

    cfg, folders = setup(tmp_path)
    make_real_ledger(cfg, folders)
    with sqlite3.connect(folders.ledger_db) as conn:
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION - 1}")
    before = folders.ledger_db.read_bytes()
    fake_executable(folders, tmp_path, code=0)
    config = tmp_path / "runner.toml"
    config.write_text(dump_config(cfg), encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", "/nao/deve/passar")
    monkeypatch.setenv("VIRTUAL_ENV", "/nao/deve/passar")
    # Este processo é "o tool": o esquema do banco é o da geração (um a menos), e o
    # tool nunca abre o banco, então nem migra nem recusa.
    result = runner.invoke(
        app, ["status", "--json", "--auditar", "--config", str(config)]
    )
    assert result.exit_code == 0, result.output
    assert "saida da geracao" in capfd.readouterr().out
    call = json.loads((tmp_path / "chamada.json").read_text(encoding="utf-8"))
    assert call["argv"][:3] == ["runner", "status", "--sem-geracao"]
    assert "--json" in call["argv"]
    assert "--auditar" in call["argv"]
    assert call["argv"][-2:] == ["--config", str(config)]
    assert "PYTHONPATH" not in call["env"]
    assert "VIRTUAL_ENV" not in call["env"]
    assert call["env"]["QUANTILICA_RUNNER_CONFIG"] == str(config)
    assert folders.ledger_db.read_bytes() == before
    assert user_version(folders.ledger_db) == SCHEMA_VERSION - 1


def test_delegated_exit_code_reaches_the_process(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    fake_executable(folders, tmp_path, code=1)
    config = tmp_path / "runner.toml"
    config.write_text(dump_config(cfg), encoding="utf-8")
    result = runner.invoke(app, ["status", "--config", str(config)])
    assert result.exit_code == 1


def test_without_a_generation_status_is_partial(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    config = tmp_path / "runner.toml"
    config.write_text(dump_config(cfg), encoding="utf-8")
    result = runner.invoke(app, ["status", "--config", str(config), "--json"])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["geracao"] is None
    assert data["ledger"] is None
    assert data["fontes"]["rtn"]["build"] is None
    assert not folders.ledger_db.exists()


def test_inside_the_generation_status_runs_locally(tmp_path: Path) -> None:
    cfg, folders = setup(tmp_path)
    make_generation(folders)
    inside = folders.geracoes / GENERATION_ID / "venv"
    placement = status_module.place_status(cfg, sem_geracao=False, prefix=inside)
    assert placement.where == "aqui"
    outside = status_module.place_status(cfg, sem_geracao=False, prefix=tmp_path)
    assert outside.where == "aqui-sem-geracao"  # a geração não tem executável
    assert status_module.place_status(cfg, sem_geracao=True).where == "aqui"


def test_delegate_returns_none_when_the_executable_cannot_start(tmp_path: Path) -> None:
    def fail(*_: Any, **__: Any) -> Any:
        raise FileNotFoundError("sumiu")

    assert (
        status_module.delegate(tmp_path / "nada", [], config_path=None, run=fail)
        is None
    )


def test_status_does_not_migrate_an_older_ledger(tmp_path: Path) -> None:
    from quantilica.runner.ledger import schema

    cfg, folders = setup(tmp_path)
    folders.ledger.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(folders.ledger_db)
    conn.execute(f"PRAGMA user_version = {schema.SCHEMA_VERSION - 1}")
    conn.commit()
    conn.close()
    with pytest.raises(status_module.LedgerOlder):
        status_module.open_ledger(cfg, folders)
    conn = sqlite3.connect(folders.ledger_db)
    assert conn.execute("PRAGMA user_version").fetchone() == (
        schema.SCHEMA_VERSION - 1,
    )
    conn.close()
