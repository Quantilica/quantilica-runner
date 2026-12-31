"""A casca que reexecuta o ``run`` na geração, e os comandos ``update``/``lock``."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from support.fake_collection import FakeCollection
from support.index_world import World
from support.round_world import GENERATION_ID, make_cfg, make_generation, make_world
from test_checks import CHECK_HELP, CLI_CODE, PYTHONS, SYNC_HELP, needs_managed
from typer.testing import CliRunner

from quantilica.runner.cli import app
from quantilica.runner.config import dump_config
from quantilica.runner.generations import exec as shell
from quantilica.runner.generations.current import read_current
from quantilica.runner.locks import RoundLock
from quantilica.runner.paths import Folders
from quantilica.runner.run import RunOptions

runner = CliRunner()


@pytest.fixture(autouse=True)
def _ajuda_sem_cor(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ajuda em texto puro e com largura fixa, qualquer que seja o terminal do host.

    Com ``FORCE_COLOR`` ou ``GITHUB_ACTIONS`` (como na CI), o Typer decide cor ao ser
    importado e o Rich intercala códigos de cor dentro dos nomes das opções; a 80
    colunas corta nomes longos. Fixa-se a decisão no momento do teste.
    """
    monkeypatch.setattr("typer.rich_utils.FORCE_TERMINAL", False)
    monkeypatch.setattr("typer.rich_utils.MAX_WIDTH", 200)


ROOT = Path(__file__).resolve().parents[2]
SECOND_ID = "20261227T000000-aaaaaaaa"
REEXEC_ENV = "QUANTILICA_RUNNER_REEXEC"


def write_config(tmp_path: Path, **kw: Any) -> tuple[Path, Folders]:
    cfg = make_cfg(tmp_path, **kw)
    path = tmp_path / "runner.toml"
    path.write_text(dump_config(cfg), encoding="utf-8")
    return path, Folders.from_config(cfg)


def make_extra_generation(folders: Folders, generation_id: str) -> Path:
    folder = folders.geracoes / generation_id
    (folder / "venv" / "bin").mkdir(parents=True)
    python = ".".join(str(n) for n in sys.version_info[:3])
    (folder / "geracao.json").write_text(
        json.dumps({"versao": 1, "id": generation_id, "python": python}),
        encoding="utf-8",
    )
    exe = folder / "venv" / "bin" / "quantilica"
    exe.write_text("#!/bin/sh\nexit 0\n")
    exe.chmod(0o755)
    return folder


def point_current(folders: Folders, generation_id: str) -> None:
    tmp = folders.geracoes / ".atual.teste"
    tmp.symlink_to(generation_id)
    os.replace(tmp, folders.current_generation)


class Recorder:
    """Troca ``os.execve``: guarda a chamada e devolve."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, list[str], dict[str, str]]] = []

    def __call__(self, path: str, argv: Sequence[str], env: Mapping[str, str]) -> None:
        self.calls.append((path, list(argv), dict(env)))


@pytest.fixture
def installed(tmp_path: Path) -> tuple[Path, Folders, Path]:
    """Configuração, pastas e o ``quantilica`` de uma geração em uso."""
    config, folders = write_config(tmp_path)
    folder = make_generation(folders)
    exe = folder / "venv" / "bin" / "quantilica"
    exe.write_text("#!/bin/sh\nexit 0\n")
    exe.chmod(0o755)
    return config, folders, exe


OUTSIDE = "/nao/e/uma/geracao"


# --- a casca ---------------------------------------------------------------------------


def test_shell_reexecs_with_a_clean_environment(
    installed: tuple[Path, Folders, Path], tmp_path: Path
) -> None:
    config, _, exe = installed
    rec = Recorder()
    params = {"fonte": "rtn", "config": config, "plano": "auto", "reconstruir": True}
    environ = {
        "PATH": "/usr/bin",
        "PYTHONPATH": "/x",
        "PYTHONHOME": "/y",
        "VIRTUAL_ENV": "/z",
        "UV_PROJECT_ENVIRONMENT": "/w",
    }
    assert shell.maybe_reexec(
        "run", params, environ=environ, prefix=tmp_path / "ferramenta", execve=rec
    )
    path, argv, env = rec.calls[0]
    assert path == str(exe)
    assert argv[:4] == ["quantilica", "runner", "run", "rtn"]
    assert "--reconstruir" in argv and argv[argv.index("--plano") + 1] == "auto"
    assert argv[argv.index("--config") + 1] == str(config)
    assert env == {"PATH": "/usr/bin", "QUANTILICA_RUNNER_CONFIG": str(config)}


def test_run_keeps_the_round_guard_active(
    installed: tuple[Path, Folders, Path], tmp_path: Path
) -> None:
    config, _, _ = installed
    rec = Recorder()
    shell.maybe_reexec(
        "run",
        {"fonte": "rtn", "config": config},
        environ={},
        prefix=OUTSIDE,
        execve=rec,
    )
    assert "--sem-geracao" not in rec.calls[0][1]
    assert REEXEC_ENV not in rec.calls[0][2]


def test_inside_a_generation_it_does_not_reexec(
    installed: tuple[Path, Folders, Path],
) -> None:
    config, folders, _ = installed
    rec = Recorder()
    venv = folders.geracoes / GENERATION_ID / "venv"
    params = {"fonte": "rtn", "config": config}
    assert not shell.maybe_reexec("run", params, environ={}, prefix=venv, execve=rec)
    assert shell.in_generation(venv)
    assert not shell.in_generation(OUTSIDE)
    assert rec.calls == []


@pytest.mark.parametrize(
    ("params", "environ"),
    [
        ({"sem_geracao": True}, {}),
        ({}, {REEXEC_ENV: "1"}),
    ],
    ids=["sem-geracao", "reexecucao-em-curso"],
)
def test_opt_outs_never_reexec(
    installed: tuple[Path, Folders, Path],
    params: dict[str, Any],
    environ: dict[str, str],
) -> None:
    config, _, _ = installed
    rec = Recorder()
    assert not shell.maybe_reexec(
        "run",
        {"fonte": "rtn", "config": config, **params},
        environ=environ,
        prefix=OUTSIDE,
        execve=rec,
    )
    assert rec.calls == []


def test_no_usable_generation_runs_here(tmp_path: Path) -> None:
    config, folders = write_config(tmp_path)
    rec = Recorder()
    params = {"fonte": "rtn", "config": config}
    assert not shell.maybe_reexec("run", params, environ={}, prefix=OUTSIDE, execve=rec)
    # geração sem executável
    make_generation(folders)
    assert not shell.maybe_reexec("run", params, environ={}, prefix=OUTSIDE, execve=rec)
    # configuração ilegível
    params = {"fonte": "rtn", "config": tmp_path / "nao-existe.toml"}
    assert not shell.maybe_reexec("run", params, environ={}, prefix=OUTSIDE, execve=rec)
    assert rec.calls == []


def test_a_failing_execve_falls_back_to_running_here(
    installed: tuple[Path, Folders, Path],
) -> None:
    config, _, _ = installed

    def broken(*_: Any) -> None:
        raise OSError("sem formato")

    assert not shell.maybe_reexec(
        "run", {"fonte": "rtn", "config": config}, environ={}, prefix=OUTSIDE,
        execve=broken,
    )  # fmt: skip


def test_default_config_comes_from_the_environment(
    installed: tuple[Path, Folders, Path],
) -> None:
    config, _, exe = installed
    rec = Recorder()
    environ = {"QUANTILICA_RUNNER_CONFIG": str(config)}
    assert shell.maybe_reexec(
        "run", {"fonte": "rtn"}, environ=environ, prefix=OUTSIDE, execve=rec
    )
    assert rec.calls[0][0] == str(exe)


def test_newer_config_version_is_left_to_the_generation(
    installed: tuple[Path, Folders, Path],
) -> None:
    config, _, exe = installed
    config.write_text(
        config.read_text(encoding="utf-8").replace("versao = 1", "versao = 2", 1),
        encoding="utf-8",
    )
    rec = Recorder()
    assert shell.maybe_reexec(
        "run",
        {"fonte": "rtn", "config": config},
        environ={},
        prefix=OUTSIDE,
        execve=rec,
    )
    assert rec.calls[0][0] == str(exe)


def test_newer_config_version_without_generation_exits_78(tmp_path: Path) -> None:
    config, _ = write_config(tmp_path)
    config.write_text(
        config.read_text(encoding="utf-8").replace("versao = 1", "versao = 2", 1),
        encoding="utf-8",
    )
    result = runner.invoke(app, ["run", "rtn", "--config", str(config)])
    assert result.exit_code == 78, result.output
    assert "versao" in result.output


def test_cli_commands_pass_through_the_shell(
    installed: tuple[Path, Folders, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    config, _, _ = installed
    seen: list[tuple[str, dict[str, Any]]] = []

    def record(command: str, params: Mapping[str, Any], **_: Any) -> bool:
        seen.append((command, dict(params)))
        return False

    monkeypatch.setattr(shell, "maybe_reexec", record)
    monkeypatch.setattr("quantilica.runner.run.run_source", lambda *a, **k: 0)
    runner.invoke(app, ["run", "rtn", "--config", str(config), "--reconstruir"])
    assert [name for name, _ in seen] == ["run"]
    assert seen[0][1]["fonte"] == "rtn" and seen[0][1]["reconstruir"] is True


def test_real_exec_replaces_the_process(tmp_path: Path) -> None:
    """O processo da ferramenta vira o da geração, com argumentos e ambiente certos."""
    config, folders = write_config(tmp_path)
    folder = make_generation(folders)
    dump = tmp_path / "chamada.json"
    exe = folder / "venv" / "bin" / "quantilica"
    exe.write_text(
        "#!/bin/sh\n"
        f'"{sys.executable}" -I -c \'import json,os,sys;'
        f'json.dump({{"argv": sys.argv[1:], "env": dict(os.environ)}}, '
        f'open(sys.argv[1], "w"))\' "{dump}" "$@"\n'
    )
    exe.chmod(0o755)
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT / "src"),
        "VIRTUAL_ENV": "/nao/vale",
    }
    code = (
        "import sys\n"
        "from quantilica.runner.cli import app\n"
        "app(prog_name='quantilica runner')\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", code, "run", "rtn", "--json", "--config", str(config)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    seen = json.loads(dump.read_text(encoding="utf-8"))
    assert seen["argv"][1:5] == ["runner", "run", "rtn", "--json"]
    assert "--sem-geracao" not in seen["argv"]
    assert "VIRTUAL_ENV" not in seen["env"] and "PYTHONPATH" not in seen["env"]
    assert seen["env"]["QUANTILICA_RUNNER_CONFIG"] == str(config)


# --- a janela entre a casca e o preparo ---------------------------------------------


def test_link_swapped_between_shell_and_prepare_reexecs_once(tmp_path: Path) -> None:
    calls: list[tuple[list[str], dict[str, str]]] = []
    messages: list[str] = []
    w = make_world(tmp_path, collection=FakeCollection(), echo=messages.append)
    folders = w.folders
    first = folders.geracoes / GENERATION_ID
    # a casca já resolveu a primeira geração e este processo é o dela
    assert shell.in_generation(first / "venv")
    assert not shell.maybe_reexec(
        "run",
        {"fonte": "rtn"},
        environ={"QUANTILICA_RUNNER_CONFIG": str(tmp_path / "x.toml")},
        prefix=first / "venv",
        execve=Recorder(),
    )
    # uma atualização troca o link antes do preparo
    make_extra_generation(folders, SECOND_ID)
    point_current(folders, SECOND_ID)

    def reexec(argv: Any, env: Any) -> int:
        calls.append((list(argv), dict(env)))
        held = RoundLock(folders).acquire_exclusive()
        getattr(held, "release", lambda: None)()
        return 0

    w.services.reexec = reexec
    assert w.run(RunOptions(plano="desligado")) == 0, messages
    assert len(calls) == 1
    argv, env = calls[0]
    assert argv[0].endswith(f"{SECOND_ID}/venv/bin/quantilica")
    assert env[REEXEC_ENV] == "1"

    # na segunda entrada o link já mudou de novo: não reexecuta, sai com 75
    again = make_world(
        tmp_path / "outra",
        collection=FakeCollection(),
        environ={"LANG": "C.UTF-8", REEXEC_ENV: "1"},
    )
    make_extra_generation(again.folders, SECOND_ID)
    point_current(again.folders, SECOND_ID)
    assert again.run() == 75
    assert len(calls) == 1


# --- comandos update e lock ---------------------------------------------------------


def test_update_without_terminal_and_with_bad_options(tmp_path: Path) -> None:
    config, _ = write_config(tmp_path)
    result = runner.invoke(app, ["update", "--config", str(config), "--esperar", "xx"])
    assert result.exit_code == 2
    result = runner.invoke(
        app, ["update", "--voltar", "--lock", "x", "--config", str(config)]
    )
    assert result.exit_code == 2


def test_update_rollback_without_target_exits_3(tmp_path: Path) -> None:
    config, _ = write_config(tmp_path)
    result = runner.invoke(app, ["update", "--voltar", "--config", str(config)])
    assert result.exit_code == 3, result.output


def test_update_and_lock_are_listed(tmp_path: Path) -> None:
    result = runner.invoke(app, ["--help"])
    for name in ("update", "lock"):
        assert name in result.output
    result = runner.invoke(app, ["update", "--help"])
    for flag in ("--lock", "--voltar", "--forcar", "--sim", "--dry-run", "--manter"):
        assert flag in result.output
    assert "--esperar" in result.output


def test_lock_command_needs_an_output_file() -> None:
    result = runner.invoke(app, ["lock"])
    assert result.exit_code == 2


def runner_world(root: Path) -> World:
    """Índices de mentira com os nomes reais da CLI e do runner."""
    world = World(root)
    world.base.publish("fk-lake", "1.0.0")
    world.quantilica.publish(
        "quantilica-cli",
        "1.0.0",
        entry_points={"console_scripts": {"quantilica": "fk_cli:main"}},
        files={"fk_cli/__init__.py": CLI_CODE.format(check=CHECK_HELP, sync=SYNC_HELP)},
    )
    world.quantilica.publish(
        "quantilica-runner",
        "1.0.0",
        requires=["quantilica-cli", 'fk-lake; extra == "lake"'],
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


@needs_managed
def test_lock_command_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    python = PYTHONS[-1]
    world = runner_world(tmp_path / "mundo")
    dados = tmp_path / "dados-b"
    config = tmp_path / "runner.toml"
    config.write_text(
        "versao = 1\n"
        '[host]\nid = "a3f9c21b"\n'
        f'[dados]\npasta = "{dados}"\n'
        f'[indice]\nquantilica = "{world.quantilica.url}"\n'
        f'base = "{world.base.url}"\npython = "{python}"\n'
        '[fontes.fk]\npapel = ["coletar", "converter"]\npacote = "fk-fetcher"\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(os, "environ", world.host_env("a"))
    saida = tmp_path / "publicado" / "pylock.toml"
    result = runner.invoke(
        app,
        [
            "lock",
            "--saida", str(saida),
            "--indice-quantilica", world.quantilica.url,
            "--indice-base", world.base.url,
            "--python", python,
            "--config", str(config),
        ],
    )  # fmt: skip
    assert result.exit_code == 0, result.output + str(result.exception)
    text = saida.read_text(encoding="utf-8")
    assert f'requires-python = "=={python}"' in text
    assert "quantilica-cli" in text and "quantilica-runner" in text

    # o lock publicado é consumível numa pasta de dados limpa
    monkeypatch.setattr(os, "environ", world.host_env("b"))
    result = runner.invoke(
        app, ["update", "--lock", str(saida), "--config", str(config), "--sim"]
    )
    assert result.exit_code == 0, result.output + str(result.exception)
    info = read_current(dados / "geracoes")
    assert info.data["python"] == python
    assert info.data["pacotes"]["quantilica-cli"] == "1.0.0"
