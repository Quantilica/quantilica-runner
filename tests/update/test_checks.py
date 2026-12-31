"""As oito conferências, as capacidades, o ``geracao.json`` e a selagem."""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
from support.index_world import (
    World,
    build_wheel,
    installed_managed_pythons,
)

from quantilica.runner.generations import checks, lockfile
from quantilica.runner.generations.checks import (
    CHECK_NAMES,
    LinkedSource,
    generation_info,
    linked_sources,
    make_read_only,
    run_checks,
)
from quantilica.runner.generations.contracts import CommandResult
from quantilica.runner.generations.current import (
    Capabilities,
    read_generation,
)
from quantilica.runner.generations.layout import (
    CHECKED_NAME,
    MOUNTING_NAME,
    begin_generation,
    make_generation_id,
)
from quantilica.runner.generations.lockfile import (
    LockInfo,
    LockOrigin,
    Uv,
    UvResult,
    generate_lock,
    lock_requirements,
    validate_lock,
)


def _probe_pythons() -> list[str]:
    with tempfile.TemporaryDirectory(prefix="quantilica-sonda-") as tmp:
        found = installed_managed_pythons(World(Path(tmp)))
    # O mundo de teste exige Python >= 3.12 (requires-python dos pacotes de mentira):
    # uma versão mais velha instalada no host não serve para o lock.
    return [p for p in found if tuple(int(n) for n in p.split(".")) >= (3, 12)]


PYTHONS = _probe_pythons()
needs_managed = pytest.mark.skipif(
    not PYTHONS, reason="nenhum Python gerenciado do uv instalado (uv python list)"
)

FK = LinkedSource("fk", ("coletar", "converter"))
CHECK_HELP = "Usage: quantilica fk check [OPTIONS]\n  --out PATH  grava o plano\n"
SYNC_HELP = (
    "Usage: quantilica fk sync [OPTIONS]\n"
    "  --from-plan PATH\n  --force\n  --summary-json PATH\n"
)

CLI_CODE = """\
import sys

CHECK_HELP = {check!r}
SYNC_HELP = {sync!r}


def main():
    a = sys.argv[1:]
    if a == ["--version"]:
        print("quantilica 1.0.0")
    elif a == ["runner", "--help"]:
        print("Usage: quantilica runner")
    elif a == ["fk", "check", "--help"]:
        print(CHECK_HELP)
    elif a == ["fk", "sync", "--help"]:
        print(SYNC_HELP)
    else:
        print("comando desconhecido", a, file=sys.stderr)
        return 2
    return 0
"""


def checks_world(root: Path, *, check_help: str = CHECK_HELP) -> World:
    """Um CLI de mentira com ``quantilica`` de verdade (script do ``uv``) e um conversor."""
    world = World(root)
    world.base.publish("fk-lake", "1.0.0")
    world.quantilica.publish(
        "fk-cli",
        "1.0.0",
        entry_points={"console_scripts": {"quantilica": "fk_cli:main"}},
        files={"fk_cli/__init__.py": CLI_CODE.format(check=check_help, sync=SYNC_HELP)},
    )
    world.quantilica.publish(
        "fk-runner", "1.0.0", requires=["fk-cli", 'fk-lake; extra == "lake"']
    )
    world.quantilica.publish(
        "fk-fetcher",
        "1.0.0",
        entry_points={"quantilica.lake": {"fk": "fk_fetcher:conv"}},
        contracts={"ds1": '[dataset]\nid = "ds1"\ncontract_version = 1\n'},
        files={
            "fk_fetcher/__init__.py": (
                "class _C:\n    contract_version = 2\nconv = _C()\n"
            )
        },
    )
    return world


# --- com o uv de verdade, sem rede, em Python gerenciado ----------------------------

BASE = ("fk-cli", "fk-runner[lake]")


class Built:
    def __init__(self, world: World, python: str, generation: Path, lock: str) -> None:
        self.world, self.python, self.generation, self.lock_text = (
            world,
            python,
            generation,
            lock,
        )
        self.info: LockInfo = validate_lock(lock)

    @property
    def venv(self) -> Path:
        return self.generation / "venv"

    def uv(self) -> Uv:
        return self.world.uv()

    def environ(self) -> dict[str, str]:
        return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": "/nada"}


def build_generation(world: World, python: str, folder: Path) -> Built:
    text = generate_lock(
        world.uv(),
        python=python,
        requirements=lock_requirements(["fk-fetcher"], BASE),
        index_base=world.base.url,
        index_quantilica=world.quantilica.url,
    )
    folder.mkdir(parents=True)
    (folder / "pylock.toml").write_text(text)
    lockfile.build_environment(
        world.uv(), python, folder / "venv", folder / "pylock.toml"
    )
    return Built(world, python, folder, text)


@pytest.fixture(scope="session")
def python() -> str:
    return PYTHONS[-1]


@pytest.fixture(scope="session")
def built(tmp_path_factory: pytest.TempPathFactory, python: str) -> Built:
    root = tmp_path_factory.mktemp("conferencias")
    return build_generation(checks_world(root / "mundo"), python, root / "geracao")


def real_checks(
    b: Built, sources: Sequence[LinkedSource] = (FK,)
) -> checks.CheckReport:
    return run_checks(b.generation, b.info, sources, b.uv(), environ=b.environ())


@needs_managed
def test_all_eight_pass_on_a_good_generation(built: Built) -> None:
    report = real_checks(built)
    assert [r.number for r in report.results] == list(range(1, 9))
    assert report.ok, report.format()
    assert report.capabilities == Capabilities(True, True, True, True)
    assert report.contracts["fk"].conversor == 2
    assert dict(report.contracts["fk"].datasets) == {"ds1": 1}
    assert report.ledger_schema is None


@needs_managed
def test_extra_package_and_missing_package_fail_check_two(
    tmp_path: Path, python: str
) -> None:
    b = build_generation(checks_world(tmp_path / "mundo"), python, tmp_path / "g")
    extra = build_wheel(tmp_path / "extra", "fk-extra", "9.9.9")
    b.uv().run(
        ["pip", "install", "--no-deps", "--no-index", "--python",
         str(lockfile.venv_python(b.venv)), str(extra)]
    )  # fmt: skip
    report = real_checks(b)
    assert [r.number for r in report.failures] == [2]
    assert (
        "fk-extra (instalado por URL) está instalado e não está no lock"
        in report.failures[0].details
    )
    uv = b.uv()
    python_path = str(lockfile.venv_python(b.venv))
    uv.run(["pip", "uninstall", "--python", python_path, "fk-extra", "fk-fetcher"])
    again = real_checks(b)
    assert 2 in [r.number for r in again.failures]
    two = next(r for r in again.failures if r.number == 2)
    assert any(
        "fk-fetcher 1.0.0 está no lock e não foi instalado" in d for d in two.details
    )


@needs_managed
def test_system_python_is_refused(built: Built, tmp_path: Path) -> None:
    system = shutil.which("python3", path="/usr/bin:/bin")
    if system is None:
        pytest.skip("sem python3 do sistema")
    root = Path(os.path.realpath(system))
    managed = built.world.python_install_dir.resolve()
    if root.is_relative_to(managed):
        pytest.skip("o python3 do sistema é um Python gerenciado")
    folder = tmp_path / "g"
    folder.mkdir()
    (folder / "pylock.toml").write_text(built.lock_text)
    subprocess.run(
        [system, "-m", "venv", "--without-pip", str(folder / "venv")],
        check=True,
        capture_output=True,
    )
    report = run_checks(folder, built.info, [], built.uv(), environ=built.environ())
    failed = {r.number: r for r in report.failures}
    assert 8 in failed
    assert any("não é um Python gerenciado" in d for d in failed[8].details)


@needs_managed
def test_python_patch_must_equal_the_lock(built: Built) -> None:
    other = LockInfo("3.0.1", built.info.sha256, built.info.packages)
    report = run_checks(
        built.generation, other, [FK], built.uv(), environ=built.environ()
    )
    (eight,) = [r for r in report.failures if r.number == 8]
    assert f"o Python da geração é {built.python} e o lock pede 3.0.1" in eight.details


@needs_managed
def test_capability_absent_in_the_help_is_recorded_as_false(
    tmp_path: Path, python: str
) -> None:
    help_without = "Usage: quantilica fk check\n  --saida PATH\n"
    b = build_generation(
        checks_world(tmp_path / "m", check_help=help_without), python, tmp_path / "g"
    )
    report = real_checks(b)
    assert report.ok
    assert report.capabilities == Capabilities(
        check_out=False, sync_from_plan=True, sync_force=True, summary_json=True
    )


@needs_managed
def test_chmod_skips_links_and_leaves_the_shared_interpreter_alone(
    built: Built, tmp_path: Path
) -> None:
    base = tmp_path / "geracoes"
    new = begin_generation(
        base, make_generation_id(built.info.sha256, datetime.now(UTC))
    )
    venv = new.path / "venv"
    lockfile.create_venv(built.uv(), built.python, venv)
    link = venv / "bin" / "python"
    assert link.is_symlink()
    target = Path(os.path.realpath(link))
    before = stat.S_IMODE(target.stat().st_mode)
    cfg_before = stat.S_IMODE((venv / "pyvenv.cfg").stat().st_mode)
    assert cfg_before & 0o200
    (new.path / "pylock.toml").write_text(built.lock_text)
    info = {
        "versao": 1,
        "id": new.id,
        "python": built.python,
    }
    checks.finalize_generation(new, info)
    assert stat.S_IMODE(target.stat().st_mode) == before
    assert link.is_symlink()
    assert not stat.S_IMODE((venv / "pyvenv.cfg").stat().st_mode) & 0o222
    assert not stat.S_IMODE((new.path / "geracao.json").stat().st_mode) & 0o222
    assert (new.path / CHECKED_NAME).exists()
    assert not (new.path / MOUNTING_NAME).exists()
    assert os.access(new.path, os.W_OK) and os.access(venv / "bin", os.W_OK)
    assert read_generation(base, new.id).python == built.python
    new.discard()


# --- chmod e geracao.json, sem uv ------------------------------------------------------


def test_make_read_only_only_touches_regular_files_and_never_follows_links(
    tmp_path: Path,
) -> None:
    outside = tmp_path / "fora"
    outside.mkdir()
    shared = outside / "python3.99"
    shared.write_text("binário")
    shared.chmod(0o755)
    gen = tmp_path / "g"
    (gen / "bin").mkdir(parents=True)
    (gen / "bin" / "python").symlink_to(shared)
    (gen / "bin" / "quebrado").symlink_to(tmp_path / "nao-existe")
    (gen / "bin" / "pasta").symlink_to(outside)
    (gen / "dado.txt").write_text("x")
    (gen / "dado.txt").chmod(0o664)
    (gen / "bin" / "exec").write_text("x")
    (gen / "bin" / "exec").chmod(0o775)
    make_read_only(gen)
    assert stat.S_IMODE(shared.stat().st_mode) == 0o755
    assert stat.S_IMODE((gen / "dado.txt").stat().st_mode) == 0o444
    assert stat.S_IMODE((gen / "bin" / "exec").stat().st_mode) == 0o555
    assert stat.S_IMODE(gen.stat().st_mode) & 0o200
    assert stat.S_IMODE((gen / "bin").stat().st_mode) & 0o200
    assert shared.read_text() == "binário"


def test_generation_info_leaves_out_packages_of_other_platforms() -> None:
    lock = LockInfo(
        "3.13.18",
        "ab" * 32,
        (("fk-cli", "1.0.0"), ("fk-win", "2.0.0")),
        (("fk-cli", "1.0.0"),),
    )
    info = generation_info(
        generation_id="g",
        created_at=datetime(2026, 12, 26, tzinfo=UTC),
        lock=lock,
        origin=LockOrigin("url", "https://exemplo.test/lock.toml"),
        uv_version="0.13.14",
        sources=[FK],
        report=checks.CheckReport((), Capabilities(True, True, True, True), {}),
    )
    assert info["pacotes"] == {"fk-cli": "1.0.0"}


def test_generation_info_is_complete_and_readable_by_the_reader(
    tmp_path: Path,
) -> None:
    lock = LockInfo(
        "3.13.18",
        "ab" * 32,
        (("Quantilica_Runner", "0.1.0"), ("fk-cli", "1.0.0")),
    )
    report = checks.CheckReport(
        (),
        Capabilities(True, False, True, False),
        {},
        ledger_schema=4,
        lake_layout=2,
    )
    stamp = datetime(2026, 12, 26, 14, 11, 29, tzinfo=UTC)
    gen_id = make_generation_id(lock.sha256, stamp)
    info = generation_info(
        generation_id=gen_id,
        created_at=stamp,
        lock=lock,
        origin=LockOrigin("url", "https://exemplo.test/lock.toml"),
        uv_version="0.13.14",
        sources=[FK],
        report=report,
    )
    assert info == {
        "versao": 1,
        "id": gen_id,
        "criada_em": "2026-12-26T14:11:29Z",
        "python": "3.13.18",
        "uv": "0.13.14",
        "lock_sha256": "ab" * 32,
        "origem_lock": "url",
        "origem_lock_detalhe": "https://exemplo.test/lock.toml",
        "pacotes": {"fk-cli": "1.0.0", "quantilica-runner": "0.1.0"},
        "fontes": ["fk"],
        "capacidades": {
            "check_out": True,
            "sync_from_plan": False,
            "sync_force": True,
            "summary_json": False,
        },
        "contratos": {},
        "runner": "0.1.0",
        "ledger_schema": 4,
        "layout_lake": 2,
    }
    base = tmp_path / "geracoes"
    new = begin_generation(base, gen_id)
    new.seal(info)
    read = read_generation(base, gen_id)
    assert read.capabilities == Capabilities(True, False, True, False)
    text = json.dumps(info)
    # Sem caminho pessoal. Não se procura o nome do usuário solto: na CI ele é
    # "runner", que aparece em "quantilica-runner" e não é vazamento.
    usuario = os.environ.get("USER", "?")
    assert "/home" not in text and f"/{usuario}" not in text


def test_linked_sources_keeps_only_linked_ones() -> None:
    from quantilica.runner.config import SourceConfig

    found = linked_sources(
        {
            "b": SourceConfig("b", ("converter",)),
            "a": SourceConfig("a", ("coletar",), ligada=True),
            "c": SourceConfig("c", ("coletar",), ligada=False),
        }
    )
    assert found == [
        LinkedSource("a", ("coletar",)),
        LinkedSource("b", ("converter",)),
    ]
    assert found[0].collects and not found[0].converts


# --- com comandos de mentira: cada conferência, o relatório inteiro, o ambiente ----------

LOCK_TEXT = """\
lock-version = "1.0"
requires-python = "==3.13.18"

[[packages]]
name = "Fk_Cli"
version = "1.0.0"

[[packages]]
name = "fk-win"
version = "2.0.0"
marker = "sys_platform == 'win32'"
"""
LOCK = validate_lock(LOCK_TEXT)
PROBE_OK = json.dumps(
    {
        "fk": {
            "conversor": 2,
            "datasets": {"ds1": 1},
            "pacote": "fk-fetcher",
            "versao": "1.0.0",
            "erro": None,
        }
    }
)


class Script:
    """Troca de ``run_command``: responde por trecho do comando e guarda as chamadas."""

    def __init__(self, tmp: Path, **replies: CommandResult) -> None:
        self.managed = tmp / "uvpython"
        self.managed.mkdir(exist_ok=True)
        self.replies: dict[str, CommandResult] = {
            "pip check": CommandResult(0),
            "pip freeze": CommandResult(0, "fk-cli==1.0.0\n"),
            "python dir": CommandResult(0, f"{self.managed}\n"),
            "_contracts_probe.py": CommandResult(0, PROBE_OK),
            "_contracts_probe.py ledger": CommandResult(0, '{"ledger_schema": 3}'),
            "_contracts_probe.py layout": CommandResult(0, '{"lake_layout": 2}'),
            "-c import sys": CommandResult(0, "3.13.18\n"),
            "--version": CommandResult(0, "quantilica 1.0.0"),
            "runner --help": CommandResult(0, "ok"),
            "fk check --help": CommandResult(0, CHECK_HELP),
            "fk sync --help": CommandResult(0, SYNC_HELP),
        }
        self.replies.update(
            {k.replace("_", " ") if False else k: v for k, v in replies.items()}
        )
        self.calls: list[tuple[list[str], dict[str, str], Path, float, float]] = []

    def __call__(
        self,
        argv: Sequence[str],
        env: Mapping[str, str],
        cwd: Path,
        timeout: float,
        kill_after: float,
    ) -> CommandResult:
        self.calls.append((list(argv), dict(env), cwd, timeout, kill_after))
        text = " ".join(argv)
        for key in sorted(self.replies, key=len, reverse=True):
            if key in text:
                return self.replies[key]
        return CommandResult(0)


def generation_dir(tmp: Path, *, editable: bool = False) -> Path:
    folder = tmp / "geracao"
    (folder / "venv" / "bin").mkdir(parents=True)
    real = tmp / "uvpython" / "cpython-3.13.18" / "bin" / "python3.13"
    real.parent.mkdir(parents=True, exist_ok=True)
    real.write_text("")
    (folder / "venv" / "bin" / "python").symlink_to(real)
    (folder / "pylock.toml").write_text(LOCK_TEXT)
    site = folder / "venv" / "lib" / "python3.13" / "site-packages"
    dist = site / "fk_cli-1.0.0.dist-info"
    dist.mkdir(parents=True)
    if editable:
        (dist / "direct_url.json").write_text(
            json.dumps({"url": "file:///x", "dir_info": {"editable": True}})
        )
    return folder


def fake_uv() -> Uv:
    return Uv(
        env={"UV_CACHE_DIR": "/cache", "PYTHONPATH": "/x"},
        runner=lambda *a: UvResult(0),
    )


def run_fake(tmp: Path, script: Script, sources: Sequence[LinkedSource] = (FK,), **kw):  # noqa: ANN003, ANN201
    folder = kw.pop("folder", None) or generation_dir(tmp)
    return run_checks(
        folder, LOCK, sources, fake_uv(),
        environ={"PATH": "/usr/bin", "PYTHONHOME": "/h", "VIRTUAL_ENV": "/v"},
        runner=script, **kw,
    )  # fmt: skip


def test_a_clean_run_passes_and_has_a_name_for_every_check(tmp_path: Path) -> None:
    report = run_fake(tmp_path, Script(tmp_path))
    assert report.ok, report.format()
    assert [r.name for r in report.results] == [CHECK_NAMES[i] for i in range(1, 9)]
    assert report.ledger_schema == 3
    assert report.lake_layout == 2
    assert "[ok] 1." in report.format()


def test_every_command_runs_outside_the_generation_with_a_clean_environment(
    tmp_path: Path,
) -> None:
    script = Script(tmp_path)
    run_fake(tmp_path, script)
    assert script.calls
    folder = tmp_path / "geracao"
    for argv, env, cwd, timeout, kill_after in script.calls:
        assert not cwd.is_relative_to(folder), argv
        assert (timeout, kill_after) == (120.0, 5.0)
        assert env["NO_COLOR"] == "1" and env["TERM"] == "dumb"
        assert not {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV"} & set(env)
    uv_calls = [c for c in script.calls if c[0][0] == "uv"]
    assert {" ".join(c[0][1:3]) for c in uv_calls} == {
        "pip check", "pip freeze", "python dir",
    }  # fmt: skip
    assert all(c[1]["UV_CACHE_DIR"] == "/cache" for c in uv_calls)
    assert not any(c[0][0] == "uv" and "--help" in c[0] for c in script.calls)


def test_failures_are_summed_and_the_report_is_complete(tmp_path: Path) -> None:
    boom = CommandResult(1, "", "falhou feio")
    script = Script(
        tmp_path,
        **{
            "pip check": boom,
            "pip freeze": CommandResult(0, "intruso==1.0\n"),
            "_contracts_probe.py": boom,
            "--version": boom,
            "fk check --help": boom,
            "fk --help": boom,
            "python dir": boom,
        },
    )
    report = run_fake(tmp_path, script, folder=generation_dir(tmp_path, editable=True))
    assert [r.number for r in report.failures] == [1, 2, 3, 4, 5, 6, 7, 8]
    text = report.format()
    for number in range(1, 9):
        assert f"[FALHOU] {number}." in text
    assert "intruso 1.0 está instalado e não está no lock" in text
    assert "fk-cli 1.0.0 está no lock e não foi instalado" in text
    assert "fk_cli-1.0.0 está instalado em modo editável" in text
    assert "falhou feio" in text


def test_lock_entries_with_a_marker_are_not_required(tmp_path: Path) -> None:
    report = run_fake(tmp_path, Script(tmp_path))
    assert report.results[1].ok  # fk-win só vale no Windows


def test_freeze_names_are_normalized(tmp_path: Path) -> None:
    script = Script(tmp_path, **{"pip freeze": CommandResult(0, "FK.cli==1.0.0\n")})
    assert run_fake(tmp_path, script).results[1].ok


def test_a_version_mismatch_is_named(tmp_path: Path) -> None:
    script = Script(tmp_path, **{"pip freeze": CommandResult(0, "fk-cli==1.0.1\n")})
    result = run_fake(tmp_path, script).results[1]
    assert not result.ok
    assert "fk-cli: instalado 1.0.1, o lock tem 1.0.0" in result.details


def test_a_converter_source_without_a_converter_fails_check_four(
    tmp_path: Path,
) -> None:
    other = LinkedSource("outra", ("converter",))
    report = run_fake(tmp_path, Script(tmp_path), [FK, other])
    assert 4 in [r.number for r in report.failures]
    assert any("outra" in d for d in report.failures[0].details)


def test_an_entry_point_that_does_not_load_fails_check_four(tmp_path: Path) -> None:
    broken = json.dumps(
        {"fk": {"conversor": None, "datasets": {}, "pacote": None, "versao": None,
                "erro": "ImportError: falta lib"}}
    )  # fmt: skip
    script = Script(tmp_path, **{"_contracts_probe.py": CommandResult(0, broken)})
    report = run_fake(tmp_path, script)
    assert any("não carrega: ImportError" in d for d in report.failures[0].details)


def test_an_invalid_contract_fails_check_seven(tmp_path: Path) -> None:
    bad = json.dumps(
        {"fk": {"conversor": None, "datasets": {"ds1": 0}, "pacote": "p",
                "versao": "1", "erro": None}}
    )  # fmt: skip
    script = Script(tmp_path, **{"_contracts_probe.py": CommandResult(0, bad)})
    report = run_fake(tmp_path, script)
    assert [r.number for r in report.failures] == [7]


def test_check_six_falls_back_to_the_group_help_when_there_is_no_check(
    tmp_path: Path,
) -> None:
    script = Script(
        tmp_path,
        **{
            "fk check --help": CommandResult(2, "", "sem check"),
            "fk --help": CommandResult(0, "Usage: fk\n  --out X\n"),
        },
    )
    report = run_fake(tmp_path, script)
    assert report.ok
    assert report.capabilities.check_out is True
    assert any(c[0][-2:] == ["fk", "--help"] for c in script.calls)


def test_capabilities_need_every_collecting_source_and_none_without_collectors(
    tmp_path: Path,
) -> None:
    only_convert = LinkedSource("fk", ("converter",))
    assert run_fake(tmp_path, Script(tmp_path), [only_convert]).capabilities == (
        Capabilities(False, False, False, False)
    )


def test_a_timeout_in_a_command_is_a_failure_with_the_reason(tmp_path: Path) -> None:
    script = Script(
        tmp_path, **{"--version": CommandResult(-9, "", "", timed_out=True)}
    )
    result = run_fake(tmp_path, script).results[4]
    assert not result.ok and "passou de 120 s" in result.details[0]


def test_the_system_interpreter_outside_the_managed_dir_fails_check_eight(
    tmp_path: Path,
) -> None:
    script = Script(tmp_path)
    other = tmp_path / "outro"
    other.mkdir()
    script.replies["python dir"] = CommandResult(0, f"{other}\n")
    result = run_fake(tmp_path, script).results[7]
    assert not result.ok and "não é um Python gerenciado" in result.details[0]


def test_the_conferences_never_use_the_real_home(tmp_path: Path) -> None:
    script = Script(tmp_path)
    run_fake(tmp_path, script)
    home = str(Path.home())
    assert not any(home in c[1].get("PATH", "") for c in script.calls)
