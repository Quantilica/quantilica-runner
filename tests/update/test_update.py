"""O fluxo do ``update``: recusas, conferência, confirmação, cópia, troca e retenção."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from support.index_world import World
from test_checks import BASE, PYTHONS, checks_world, needs_managed

from quantilica.runner.build import (
    BuildState,
    load_rebuild_request,
    write_json_atomic,
)
from quantilica.runner.config import RunnerConfig, parse_config
from quantilica.runner.contract_diff import ContractSnapshot
from quantilica.runner.generations.checks import CheckReport, CheckResult
from quantilica.runner.generations.contracts import (
    CommandResult,
    ProbeEntry,
    snapshots_of,
)
from quantilica.runner.generations.current import read_current
from quantilica.runner.generations.layout import (
    CHECKED_NAME,
    MOUNTING_NAME,
    UpdateLock,
    list_generations,
)
from quantilica.runner.generations.lockfile import (
    LockError,
    Uv,
    UvFailed,
    UvResult,
    generate_lock,
    lock_requirements,
)
from quantilica.runner.generations.update import (
    UpdateHooks,
    UpdateOptions,
    UpdateOutcome,
    UpdateServices,
    backup_ledger,
    package_changes,
    run_update,
)
from quantilica.runner.ledger import db, schema
from quantilica.runner.locks import Busy, RoundLock
from quantilica.runner.paths import Folders

PY = "3.13.1"
START = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)


# --- mundo de mentira, sem uv e sem rede ------------------------------------------


def lock_text(*packages: tuple[str, str], python: str = PY) -> str:
    rows = "".join(
        f'\n[[packages]]\nname = "{n}"\nversion = "{v}"\n'
        'wheels = [{ url = "file:///x.whl", hashes = { sha256 = "aa" } }]\n'
        for n, v in packages
    )
    return f'lock-version = "1.0"\nrequires-python = "=={python}"\n{rows}'


LOCK_A = lock_text(("fk-cli", "1"), ("fk-fetcher", "1"))
LOCK_B = lock_text(("fk-cli", "1"), ("fk-fetcher", "2"), ("fk-novo", "1"))
LOCK_C = lock_text(("fk-cli", "2"), ("fk-fetcher", "2"))


def fake_uv(pythons: Sequence[str] = (PY,), calls: list[Any] | None = None) -> Uv:
    def runner(
        argv: Sequence[str],
        env: Mapping[str, str],
        cwd: Path | None,
        timeout: float | None,
    ) -> UvResult:
        args = list(argv[1:])
        if calls is not None:
            calls.append((args, dict(env), cwd))
        if args == ["--version"]:
            return UvResult(0, "uv 0.13.14 (fake)\n")
        if args[:2] == ["python", "list"]:
            return UvResult(0, json.dumps([{"version": v} for v in pythons]))
        if args[:1] == ["export"] and cwd is not None:
            (cwd / "pylock.toml").write_text(LOCK_A, encoding="utf-8")
        return UvResult(0)

    return Uv(env={"HOME": "/nada"}, runner=runner)


def fake_assemble(uv: Uv, python: str, venv: Path, lock: Path) -> None:
    bin_dir = venv / "bin"
    bin_dir.mkdir(parents=True)
    for name, body in (("python", "#!/bin/sh\nexit 0\n"), ("quantilica", QUANTILICA)):
        path = bin_dir / name
        path.write_text(body)
        path.chmod(0o755)


QUANTILICA = '#!/bin/sh\necho "quantilica 1.0.0"\n'


class Rig:
    """Uma instalação de mentira: configuração, relógio e serviços injetados."""

    def __init__(self, tmp: Path, *, uv: Uv | None = None) -> None:
        self.tmp = tmp
        self.cfg = make_cfg(tmp / "dados")
        self.folders = Folders.from_config(self.cfg)
        self.moment = START
        self.out: list[str] = []
        self.ok = True
        self.schema: int | None = None
        self.layout: int | None = None
        self.contracts: dict[str, dict[str, Any]] = {}
        self.backups: list[tuple[Path, Path, Path]] = []
        self.counter = 0
        self.uv = uv or fake_uv()

    def now(self) -> datetime:
        self.moment += timedelta(minutes=1)
        return self.moment

    def check(self, generation: Path, *args: Any, **kwargs: Any) -> CheckReport:
        results = tuple(
            CheckResult(n, self.ok or n != 2, ("quebrou",)) for n in range(1, 9)
        )
        entries = {
            name: ProbeEntry(
                name, c.get("conversor"), c.get("datasets", {}), "fk-fetcher", "1"
            )
            for name, c in self.contracts.items()
        }
        return CheckReport(
            results,
            contracts=entries,
            ledger_schema=self.schema,
            lake_layout=self.layout,
        )

    def backup(self, python: Path, db_path: Path, dest: Path) -> Path:
        self.backups.append((python, db_path, dest))
        return dest / "ledger-20261226T120000.db"

    def services(self, **over: Any) -> UpdateServices:
        values: dict[str, Any] = {
            "uv": self.uv,
            "environ": {"PATH": os.environ.get("PATH", "")},
            "now": self.now,
            "out": self.out.append,
            "assemble": fake_assemble,
            "check": self.check,
            "backup": self.backup,
            "handle_signals": False,
        }
        values.update(over)
        return UpdateServices(**values)

    def update(
        self,
        text: str | None = LOCK_A,
        *,
        services: UpdateServices | None = None,
        **options: Any,
    ) -> UpdateOutcome:
        if text is not None:
            self.counter += 1
            lock = self.tmp / f"lock-{self.counter}.toml"
            lock.write_text(text, encoding="utf-8")
            options.setdefault("lock", str(lock))
        return run_update(
            self.cfg, UpdateOptions(**options), services or self.services()
        )

    def generations(self) -> list[str]:
        return list_generations(self.folders.geracoes)

    def current(self) -> str | None:
        link = self.folders.geracoes / "atual"
        return os.readlink(link) if link.is_symlink() else None

    def history(self) -> str:
        path = self.folders.geracoes / "historico"
        return path.read_text() if path.exists() else ""


def make_cfg(folder: Path, **index: str) -> RunnerConfig:
    raw: dict[str, Any] = {
        "versao": 1,
        "host": {"id": "a3f9c21b"},
        "dados": {"pasta": str(folder)},
        "fontes": {"fk": {"papel": ["converter"], "pacote": "fk-fetcher"}},
    }
    if index:
        raw["indice"] = index
    return parse_config(raw)


@pytest.fixture
def rig(tmp_path: Path) -> Rig:
    return Rig(tmp_path)


def hold_round_lock(folders: Folders, mode: int = fcntl.LOCK_SH) -> int:
    folders.travas.mkdir(parents=True, exist_ok=True)
    fd = os.open(folders.round_lock, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    fcntl.flock(fd, mode | fcntl.LOCK_NB)
    return fd


# --- primeira geração, nada a atualizar e troca --------------------------------------


def test_first_update_creates_and_promotes(rig: Rig) -> None:
    outcome = rig.update()
    assert outcome.exit_code == 0, outcome.message
    (gen_id,) = rig.generations()
    assert rig.current() == gen_id and outcome.generation == gen_id
    folder = rig.folders.geracoes / gen_id
    assert (folder / CHECKED_NAME).is_file()
    assert not (folder / MOUNTING_NAME).exists()
    data = read_current(rig.folders.geracoes).data
    assert data["python"] == PY and data["origem_lock"] == "arquivo"
    assert data["pacotes"] == {"fk-cli": "1", "fk-fetcher": "1"}
    assert rig.history().split()[1:] == ["promover", gen_id, "-"]
    assert any("Atualização (nenhuma) -> " in line for line in rig.out)
    assert "quantilica 1.0.0" in outcome.message


def test_same_lock_is_nothing_to_update_unless_forced(rig: Rig) -> None:
    rig.update()
    before = rig.generations()
    again = rig.update()
    assert again.exit_code == 0 and "Nada a atualizar" in again.message
    assert rig.generations() == before
    forced = rig.update(force=True)
    assert forced.exit_code == 0 and len(rig.generations()) == 2


def test_second_update_records_the_previous_in_the_history(rig: Rig) -> None:
    first = rig.update(LOCK_A).generation
    second = rig.update(LOCK_B).generation
    assert rig.current() == second
    assert rig.history().splitlines()[-1].split()[1:] == ["promover", second, first]
    screen = "\n".join(rig.out)
    assert "Pacotes que mudam: fk-fetcher 1 -> 2, fk-novo novo -> 1 (2 de 3)" in screen


def test_package_changes_lists_added_removed_and_changed() -> None:
    assert package_changes({"a": "1", "b": "1"}, {"a": "2", "c": "1"}) == [
        "a 1 -> 2",
        "b 1 -> removido",
        "c novo -> 1",
    ]


def test_dry_run_creates_nothing(rig: Rig) -> None:
    rig.update(LOCK_A)
    before = (rig.generations(), rig.current(), rig.history())
    outcome = rig.update(LOCK_B, dry_run=True)
    assert outcome.exit_code == 0 and "Simulação" in outcome.message
    assert outcome.generation and outcome.generation not in rig.generations()
    assert (rig.generations(), rig.current(), rig.history()) == before


def test_packages_of_other_platforms_are_not_listed(rig: Rig) -> None:
    foreign = (
        '\n[[packages]]\nname = "fk-fora"\nversion = "9"\n'
        f"marker = \"sys_platform != '{sys.platform}'\"\n"
        'wheels = [{ url = "file:///y.whl", hashes = { sha256 = "bb" } }]\n'
    )
    text = LOCK_A + foreign
    dry = rig.update(text, dry_run=True)
    assert "2 de 2 pacotes mudam" in dry.message
    outcome = rig.update(text)
    assert outcome.exit_code == 0, outcome.message
    data = read_current(rig.folders.geracoes).data
    assert data["pacotes"] == {"fk-cli": "1", "fk-fetcher": "1"}
    assert not any("fk-fora" in line for line in rig.out)


def test_retention_keeps_the_newest_and_the_destination(rig: Rig) -> None:
    ids = [rig.update(text).generation for text in (LOCK_A, LOCK_B, LOCK_C)]
    ids.append(rig.update(LOCK_A, force=True, keep=2).generation)
    assert rig.generations() == sorted(ids[2:])
    assert rig.current() == ids[3]


def test_dead_assembly_is_swept_at_the_start(rig: Rig) -> None:
    dead = rig.folders.geracoes / "20261225T000000-aaaaaaaa"
    dead.mkdir(parents=True)
    (dead / MOUNTING_NAME).write_text(json.dumps({"pid": 4194000, "starttime": 1}))
    rig.update()
    assert dead.name not in rig.generations()


# --- recusas --------------------------------------------------------------------------


CHILD = """\
import fcntl, os, sys, time
fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT, 0o600)
fcntl.flock(fd, fcntl.LOCK_SH)
open(sys.argv[2], "w").write("pronto")
sys.stdin.read()
"""


def test_refused_with_round_running(rig: Rig) -> None:
    rig.update(LOCK_A)
    before = (rig.generations(), rig.current(), rig.history())
    marker = rig.tmp / "pronto"
    child = subprocess.Popen(
        [sys.executable, "-c", CHILD, str(rig.folders.round_lock), str(marker)],
        stdin=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 120
        while not marker.exists():
            assert time.monotonic() < deadline, "o filho não segurou a trava"
            time.sleep(0.02)
        assembled: list[Path] = []

        def spy(uv: Uv, python: str, venv: Path, lock: Path) -> None:
            assembled.append(venv)
            fake_assemble(uv, python, venv, lock)

        outcome = rig.update(LOCK_B, services=rig.services(assemble=spy))
    finally:
        assert child.stdin is not None
        child.stdin.close()
        child.wait(timeout=60)
    assert outcome.exit_code == 75
    assert assembled == [], "a recusa deve vir antes de montar qualquer coisa"
    assert (rig.generations(), rig.current(), rig.history()) == before


def test_refused_at_swap_removes_generation(rig: Rig) -> None:
    rig.update(LOCK_A)
    before = (rig.generations(), rig.current(), rig.history())
    held: list[int] = []
    hooks = UpdateHooks(before_swap=lambda: held.append(hold_round_lock(rig.folders)))
    try:
        outcome = rig.update(LOCK_B, services=rig.services(hooks=hooks))
    finally:
        for fd in held:
            os.close(fd)
    assert held and outcome.exit_code == 75
    assert (rig.generations(), rig.current(), rig.history()) == before


def test_another_update_in_progress_is_75(rig: Rig) -> None:
    with UpdateLock(rig.folders.geracoes):
        outcome = rig.update()
    assert outcome.exit_code == 75 and "outra atualização" in outcome.message
    assert rig.generations() == []


def test_failed_check_removes_generation_and_reports_everything(rig: Rig) -> None:
    rig.update(LOCK_A)
    before = (rig.generations(), rig.current(), rig.history())
    rig.ok = False
    outcome = rig.update(LOCK_B)
    assert outcome.exit_code == 1
    assert "FALHOU" in outcome.message and "removida" in outcome.message
    assert (rig.generations(), rig.current(), rig.history()) == before


def test_failed_assembly_removes_generation(rig: Rig) -> None:
    def broken(uv: Uv, python: str, venv: Path, lock: Path) -> None:
        venv.mkdir(parents=True)
        raise UvFailed(["uv", "pip"], 2, "falhou")

    outcome = rig.update(services=rig.services(assemble=broken))
    assert outcome.exit_code == 1 and "montagem falhou" in outcome.message
    assert rig.generations() == [] and rig.current() is None


def test_missing_uv_is_a_failure(rig: Rig) -> None:
    def runner(*args: Any) -> UvResult:
        raise FileNotFoundError("uv")

    uv = Uv(env={}, runner=runner)
    outcome = rig.update(services=rig.services(uv=uv))
    assert outcome.exit_code == 1 and "uv indisponível" in outcome.message


def test_lock_without_the_python_installed_names_the_command(rig: Rig) -> None:
    uv = fake_uv(pythons=("3.12.1",))
    env = {"UV_PYTHON_DOWNLOADS": "never"}
    outcome = rig.update(services=rig.services(uv=uv, environ=env))
    assert outcome.exit_code == 1
    assert f"uv python install {PY}" in outcome.message
    assert rig.generations() == []


def test_sdist_only_lock_is_refused_before_creating_anything(rig: Rig) -> None:
    text = LOCK_A + (
        '\n[[packages]]\nname = "gama"\nversion = "3"\n'
        'sdist = { url = "file:///x", hashes = { sha256 = "dd" } }\n'
    )
    outcome = rig.update(text)
    assert outcome.exit_code == 1 and "gama" in outcome.message
    assert rig.generations() == []


def test_generated_lock_uses_indexes_and_the_linked_sources(tmp_path: Path) -> None:
    calls: list[Any] = []
    rig = Rig(tmp_path, uv=fake_uv(calls=calls))
    rig.cfg = make_cfg(
        tmp_path / "dados",
        quantilica="https://q.example/simple/",
        base="https://b.example/simple/",
    )
    outcome = rig.update(None)
    assert outcome.exit_code == 0, outcome.message
    lock_call = next(c for c in calls if c[0][:1] == ["lock"])
    args = lock_call[0]
    assert lock_call[1]["UV_DEFAULT_INDEX"] == "https://b.example/simple/"
    assert lock_call[1]["UV_INDEX"] == "https://q.example/simple/"
    assert "--index" not in args and "--default-index" not in args
    assert "--managed-python" in args and args[args.index("--python") + 1] == PY
    assert lock_call[1]["UV_NO_CONFIG"] == "1"
    data = read_current(rig.folders.geracoes).data
    assert data["origem_lock"] == "indice"
    assert data["origem_lock_detalhe"] == "https://q.example/simple/"


# --- confirmação --------------------------------------------------------------------


def contract(conversor: int | None, **datasets: int) -> dict[str, Any]:
    return {"fk": {"conversor": conversor, "datasets": datasets}}


@pytest.fixture
def changing(rig: Rig) -> Rig:
    rig.contracts = contract(2, ds1=1)
    rig.update(LOCK_A)
    rig.contracts = contract(3, ds1=1)
    return rig


def test_converter_contract_change_asks_confirmation(changing: Rig) -> None:
    rig = changing
    before = (rig.generations(), rig.current(), rig.history())
    outcome = rig.update(LOCK_B)
    assert outcome.exit_code == 20 and "--sim" in outcome.message
    assert (rig.generations(), rig.current(), rig.history()) == before
    assert load_rebuild_request(rig.folders, "fk") is None
    screen = "\n".join(rig.out)
    assert "fk" in screen and "contrato 2 -> 3" in screen
    assert "custo: não medido" in screen


def test_yes_swaps_and_records_the_authorization(changing: Rig) -> None:
    rig = changing
    outcome = rig.update(LOCK_B, yes=True)
    assert outcome.exit_code == 0
    request = load_rebuild_request(rig.folders, "fk")
    assert request is not None and request.autorizada and request.origem == "contrato"
    (antes, depois) = (
        snapshots_of(contract(2, ds1=1))["fk"],
        snapshots_of(contract(3, ds1=1))["fk"],
    )
    assert request.authorizes(antes, depois)
    assert rig.current() == outcome.generation


def test_dataset_only_change_asks_confirmation(rig: Rig) -> None:
    rig.contracts = contract(None, ds1=2)
    rig.update(LOCK_A)
    rig.contracts = contract(None, ds1=3)
    outcome = rig.update(LOCK_B)
    assert outcome.exit_code == 20
    assert "datasets: ds1 2 -> 3" in "\n".join(rig.out)
    assert rig.update(LOCK_B, yes=True).exit_code == 0


def test_terminal_answer_decides(changing: Rig) -> None:
    rig = changing
    asked: list[str] = []

    def no(question: str) -> bool:
        asked.append(question)
        return False

    refused = rig.update(LOCK_B, services=rig.services(confirm=no))
    assert refused.exit_code == 20 and asked == ["Confirma? [s/N]"]
    assert load_rebuild_request(rig.folders, "fk") is None
    accepted = rig.update(LOCK_B, services=rig.services(confirm=lambda q: True))
    assert accepted.exit_code == 0
    assert load_rebuild_request(rig.folders, "fk") is not None


def test_no_confirmation_without_a_contract_change(rig: Rig) -> None:
    rig.contracts = contract(2, ds1=1)
    rig.update(LOCK_A)

    def never(question: str) -> bool:
        raise AssertionError("não devia perguntar")

    outcome = rig.update(LOCK_B, services=rig.services(confirm=never))
    assert outcome.exit_code == 0
    assert load_rebuild_request(rig.folders, "fk") is None


def test_the_before_is_the_last_build_not_the_generation_in_use(rig: Rig) -> None:
    rig.contracts = contract(3, ds1=1)
    rig.update(LOCK_A)
    state = BuildState(
        assinatura="x",
        pendentes=0,
        snapshot=ContractSnapshot.from_contratos({"conversor": 2, "datasets": {}}, 1),
    )
    write_json_atomic(rig.folders.build_state("fk"), state.to_json())
    outcome = rig.update(LOCK_B)
    assert outcome.exit_code == 20 and "contrato 2 -> 3" in "\n".join(rig.out)
    assert rig.update(LOCK_B, yes=True).exit_code == 0
    request = load_rebuild_request(rig.folders, "fk")
    assert request is not None
    assert request.contrato_antes == state.snapshot.contratos()


def test_a_source_not_linked_for_converting_does_not_rebuild(rig: Rig) -> None:
    rig.cfg = parse_config(
        {
            "versao": 1,
            "host": {"id": "a3f9c21b"},
            "dados": {"pasta": str(rig.tmp / "dados")},
            "fontes": {"fk": {"papel": ["coletar"], "pacote": "fk-fetcher"}},
        }
    )
    rig.contracts = contract(2)
    rig.update(LOCK_A)
    rig.contracts = contract(3)
    assert rig.update(LOCK_B).exit_code == 0


# --- cópia do ledger ----------------------------------------------------------------


def make_ledger(rig: Rig) -> Path:
    rig.folders.ledger.mkdir(parents=True, exist_ok=True)
    db.open_ledger(str(rig.folders.ledger_db))
    return rig.folders.ledger_db


def test_ledger_is_copied_before_the_swap_when_the_schema_changes(rig: Rig) -> None:
    rig.schema = 1
    first = rig.update(LOCK_A).generation
    make_ledger(rig)
    rig.schema = 2
    outcome = rig.update(LOCK_B)
    assert outcome.exit_code == 0 and rig.current() == outcome.generation
    ((python, path, dest),) = rig.backups
    assert python == rig.folders.geracoes / str(first) / "venv" / "bin" / "python"
    assert path == rig.folders.ledger_db and dest == rig.folders.ledger_copies
    assert any("Cópia do ledger" in line for line in rig.out)


def test_ledger_is_not_copied_when_the_schema_is_the_same(rig: Rig) -> None:
    rig.schema = 1
    rig.update(LOCK_A)
    make_ledger(rig)
    rig.update(LOCK_B)
    assert rig.backups == []


def test_no_copy_when_there_is_no_ledger_yet(rig: Rig) -> None:
    rig.schema = 1
    rig.update(LOCK_A)
    rig.schema = 2
    rig.update(LOCK_B)
    assert rig.backups == []


def test_failed_copy_stops_the_swap(rig: Rig) -> None:
    rig.schema = 1
    rig.update(LOCK_A)
    make_ledger(rig)
    rig.schema = 2
    before = (rig.generations(), rig.current(), rig.history())

    def broken(python: Path, db_path: Path, dest: Path) -> Path:
        raise LockError("a cópia do ledger falhou: sem espaço")

    outcome = rig.update(LOCK_B, services=rig.services(backup=broken))
    assert outcome.exit_code == 1 and "sem espaço" in outcome.message
    assert (rig.generations(), rig.current(), rig.history()) == before


def test_backup_runs_inside_the_generation_with_isolated_python(tmp_path: Path) -> None:
    path = tmp_path / "ledger" / "ledger.db"
    path.parent.mkdir()
    db.open_ledger(str(path))
    seen: list[list[str]] = []

    def spy(argv: Sequence[str], *rest: Any) -> CommandResult:
        seen.append(list(argv))
        from quantilica.runner.generations.contracts import run_command

        return run_command(argv, *rest)  # type: ignore[arg-type]

    copy = backup_ledger(
        Path(sys.executable),
        path,
        tmp_path / "ledger" / "copias",
        environ=os.environ,
        runner=spy,
    )
    assert copy.is_file() and copy.parent.name == "copias"
    assert seen[0][1] == "-I"
    import sqlite3

    conn = sqlite3.connect(copy)
    try:
        assert conn.execute("PRAGMA user_version").fetchone() == (
            schema.SCHEMA_VERSION,
        )
    finally:
        conn.close()


def test_backup_failure_in_the_generation_is_an_error(tmp_path: Path) -> None:
    missing = tmp_path / "nada.db"
    with pytest.raises(LockError, match="falhou"):
        backup_ledger(Path(sys.executable), missing, tmp_path / "copias")


# --- --esperar ----------------------------------------------------------------------


class FakeTime:
    def __init__(self, on_sleep: Callable[[int], None] | None = None) -> None:
        self.t = 0.0
        self.sleeps = 0
        self.on_sleep = on_sleep

    def clock(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.sleeps += 1
        self.t += seconds
        if self.on_sleep is not None:
            self.on_sleep(self.sleeps)


def test_wait_takes_lock_when_round_ends(rig: Rig) -> None:
    rig.update(LOCK_A)
    fd = hold_round_lock(rig.folders)

    def on_sleep(n: int) -> None:
        if n == 3:
            os.close(fd)

    fake = FakeTime(on_sleep)
    services = rig.services(clock=fake.clock, sleep=fake.sleep, step=5.0)
    try:
        outcome = rig.update(LOCK_B, services=services, wait=600.0)
    finally:
        with_closed = fake.sleeps >= 3
    assert with_closed and outcome.exit_code == 0
    assert rig.current() == outcome.generation


def test_wait_times_out_with_75(rig: Rig) -> None:
    rig.update(LOCK_A)
    before = (rig.generations(), rig.current(), rig.history())
    fd = hold_round_lock(rig.folders)
    fake = FakeTime()
    services = rig.services(clock=fake.clock, sleep=fake.sleep, step=5.0)
    try:
        outcome = rig.update(LOCK_B, services=services, wait=30.0)
    finally:
        os.close(fd)
    assert outcome.exit_code == 75 and "prazo" in outcome.message
    assert fake.t >= 30.0
    assert (rig.generations(), rig.current(), rig.history()) == before
    # a barreira foi solta: uma rodada nova entra
    taken = RoundLock(rig.folders).acquire_shared(wait=0.0)
    assert not isinstance(taken, Busy)
    taken.release()


def test_new_round_during_wait_is_postponed(rig: Rig) -> None:
    rig.update(LOCK_A)
    fd = hold_round_lock(rig.folders)
    seen: list[Any] = []

    def on_sleep(n: int) -> None:
        if n == 1:
            seen.append(RoundLock(rig.folders).acquire_shared(wait=0.0))
        if n == 2:
            os.close(fd)

    fake = FakeTime(on_sleep)
    services = rig.services(clock=fake.clock, sleep=fake.sleep, step=5.0)
    outcome = rig.update(LOCK_B, services=services, wait=600.0)
    assert outcome.exit_code == 0
    (busy,) = seen
    assert isinstance(busy, Busy) and busy.reason == "atualizacao"


# --- interrupção ----------------------------------------------------------------------


def test_sigterm_before_the_swap_removes_the_generation(rig: Rig) -> None:
    rig.update(LOCK_A)
    before = (rig.generations(), rig.current(), rig.history())
    previous = signal.getsignal(signal.SIGTERM)
    hooks = UpdateHooks(before_swap=lambda: os.kill(os.getpid(), signal.SIGTERM))
    outcome = rig.update(
        LOCK_B, services=rig.services(hooks=hooks, handle_signals=True)
    )
    assert outcome.exit_code == 143
    assert (rig.generations(), rig.current(), rig.history()) == before
    assert signal.getsignal(signal.SIGTERM) == previous


def test_sigterm_after_the_swap_keeps_the_generation_in_use(rig: Rig) -> None:
    rig.update(LOCK_A)
    hooks = UpdateHooks(after_swap=lambda: os.kill(os.getpid(), signal.SIGTERM))
    outcome = rig.update(
        LOCK_B, services=rig.services(hooks=hooks, handle_signals=True)
    )
    assert outcome.exit_code == 143
    (_, new) = rig.generations()
    assert rig.current() == new
    assert (rig.folders.geracoes / new / CHECKED_NAME).is_file()


# --- com o uv de verdade: dois hosts e mudança de contrato ---------------------------


def real_services(world: World, host: str, **over: Any) -> UpdateServices:
    env = world.host_env(host)
    values: dict[str, Any] = {
        "uv": world.uv(host),
        "environ": env,
        "handle_signals": False,
    }
    values.update(over)
    return UpdateServices(**values)


def real_cfg(base: Path, world: World, python: str) -> RunnerConfig:
    return parse_config(
        {
            "versao": 1,
            "host": {"id": "a3f9c21b"},
            "dados": {"pasta": str(base)},
            "indice": {
                "quantilica": world.quantilica.url,
                "base": world.base.url,
                "python": python,
            },
            "fontes": {
                "fk": {"papel": ["coletar", "converter"], "pacote": "fk-fetcher"}
            },
        }
    )


def real_lock(world: World, python: str) -> str:
    return generate_lock(
        world.uv(),
        python=python,
        requirements=lock_requirements(["fk-fetcher"], BASE),
        index_base=world.base.url,
        index_quantilica=world.quantilica.url,
    )


def installed_files(generation: Path) -> dict[str, str]:
    """Arquivos do ``site-packages`` com o sha256.

    Sem ``bin/`` e ``__pycache__``, e sem os ``RECORD``, que listam os scripts de
    ``bin/`` com o hash de um conteúdo que traz o caminho da geração.
    """
    found: dict[str, str] = {}
    for site in (generation / "venv").glob("lib/python*/site-packages"):
        for path in sorted(site.rglob("*")):
            if (
                path.is_file()
                and "__pycache__" not in path.parts
                and path.name != "RECORD"
            ):
                relative = path.relative_to(site).as_posix()
                found[relative] = hashlib.sha256(path.read_bytes()).hexdigest()
    return found


@needs_managed
def test_same_lock_same_environment(tmp_path: Path) -> None:
    python = PYTHONS[-1]
    world = checks_world(tmp_path / "mundo")
    lock = tmp_path / "pylock.toml"
    lock.write_text(real_lock(world, python), encoding="utf-8")
    results: dict[str, tuple[str, dict[str, str]]] = {}
    for host in ("a", "b"):
        cfg = real_cfg(tmp_path / f"dados-{host}", world, python)
        outcome = run_update(
            cfg, UpdateOptions(lock=str(lock)), real_services(world, host)
        )
        assert outcome.exit_code == 0, outcome.message
        folders = Folders.from_config(cfg)
        info = read_current(folders.geracoes)
        freeze = world.uv(host).run(
            ["pip", "freeze", "--python", str(info.path / "venv" / "bin" / "python")]
        )
        results[host] = (freeze.stdout, installed_files(info.path))
        assert info.data["python"] == python
        assert info.data["capacidades"]["check_out"] is True
    assert results["a"][0] == results["b"][0] and results["a"][0].strip()
    assert results["a"][1] == results["b"][1] and results["a"][1]


def release(world: World, conversor: int | None, ds1: int) -> None:
    declared = f"    contract_version = {conversor}\n" if conversor else "    pass\n"
    world.quantilica.publish(
        "fk-fetcher",
        f"1.{ds1}.{conversor or 0}",
        entry_points={"quantilica.lake": {"fk": "fk_fetcher:conv"}},
        contracts={"ds1": f'[dataset]\nid = "ds1"\ncontract_version = {ds1}\n'},
        files={"fk_fetcher/__init__.py": f"class _C:\n{declared}conv = _C()\n"},
    )


@needs_managed
@pytest.mark.parametrize(
    ("first", "second", "expected"),
    [
        ((2, 1), (3, 1), "contrato 2 -> 3"),
        ((None, 2), (None, 3), "datasets: ds1 2 -> 3"),
    ],
    ids=["conversor", "so-dataset"],
)
def test_real_contract_change_asks_confirmation_and_rolls_back(
    tmp_path: Path,
    first: tuple[int | None, int],
    second: tuple[int | None, int],
    expected: str,
) -> None:
    python = PYTHONS[-1]
    world = checks_world(tmp_path / "mundo")
    release(world, *first)
    cfg = real_cfg(tmp_path / "dados", world, python)
    folders = Folders.from_config(cfg)
    one = run_update(
        cfg,
        UpdateOptions(lock=_write(tmp_path / "um", real_lock(world, python))),
        real_services(world, "a"),
    )
    assert one.exit_code == 0, one.message
    release(world, *second)
    lock_two = _write(tmp_path / "dois", real_lock(world, python))
    out: list[str] = []
    refused = run_update(
        cfg,
        UpdateOptions(lock=lock_two),
        real_services(world, "a", out=out.append),
    )
    assert refused.exit_code == 20, refused.message
    assert expected in "\n".join(out)
    assert list_generations(folders.geracoes) == [one.generation]
    accepted = run_update(
        cfg, UpdateOptions(lock=lock_two, yes=True), real_services(world, "a")
    )
    assert accepted.exit_code == 0, accepted.message
    assert load_rebuild_request(folders, "fk") is not None
    back = run_update(cfg, UpdateOptions(rollback=True), real_services(world, "a"))
    assert back.exit_code == 0 and back.generation == one.generation
    assert read_current(folders.geracoes).id == one.generation


def _write(path: Path, text: str) -> str:
    path.write_text(text, encoding="utf-8")
    return str(path)


def test_a_generation_with_an_older_ledger_schema_is_refused(rig: Rig) -> None:
    rig.schema = schema.SCHEMA_VERSION
    first = rig.update(LOCK_A).generation
    make_ledger(rig)
    before = (rig.generations(), rig.current(), rig.history())
    rig.schema = schema.SCHEMA_VERSION - 1
    outcome = rig.update(LOCK_B)
    assert outcome.exit_code == 1 and "esquema" in outcome.message
    assert (rig.generations(), rig.current(), rig.history()) == before
    assert rig.current() == first


def test_the_authorization_is_recorded_before_the_swap(changing: Rig) -> None:
    rig = changing
    seen: list[bool] = []

    def after() -> None:
        seen.append(load_rebuild_request(rig.folders, "fk") is not None)
        raise SystemExit(9)

    hooks = UpdateHooks(after_swap=after)
    with pytest.raises(SystemExit):
        rig.update(LOCK_B, yes=True, services=rig.services(hooks=hooks))
    assert seen == [True]
    assert load_rebuild_request(rig.folders, "fk") is not None


def test_a_lake_layout_change_is_on_the_screen_and_asks_confirmation(rig: Rig) -> None:
    rig.contracts = contract(2, ds1=1)
    rig.layout = 1
    rig.update(LOCK_A)
    rig.layout = 2
    before = (rig.generations(), rig.current(), rig.history())
    outcome = rig.update(LOCK_B)
    assert outcome.exit_code == 20
    assert (rig.generations(), rig.current(), rig.history()) == before
    assert "layout 1 -> 2" in "\n".join(rig.out)
    confirmed = rig.update(LOCK_B, yes=True)
    assert confirmed.exit_code == 0
    request = load_rebuild_request(rig.folders, "fk")
    assert request is not None
    assert (request.layout_antes, request.layout_depois) == (1, 2)
