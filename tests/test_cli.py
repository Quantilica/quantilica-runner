"""Grupo ``runner`` da CLI: importação leve, opções, códigos de saída e unidades."""

from __future__ import annotations

import json
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
from support.round_world import make_cfg
from typer.testing import CliRunner

import quantilica.runner.run as run_module
from quantilica.runner.cli import app
from quantilica.runner.config import dump_config
from quantilica.runner.paths import Folders
from quantilica.runner.run import RunOptions, exitcodes
from quantilica.runner.run.summary import Summary, record

runner = CliRunner()
ROOT = Path(__file__).resolve().parents[1]


def write_config(tmp_path: Path, **kw: Any) -> Path:
    cfg = make_cfg(tmp_path, **kw)
    path = tmp_path / "runner.toml"
    path.write_text(dump_config(cfg), encoding="utf-8")
    return path


def child(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )


# --- importação leve -----------------------------------------------------------------


def test_import_and_help_stay_light() -> None:
    result = child(
        "import sys\n"
        "import quantilica.runner.cli as cli\n"
        "try:\n"
        "    cli.app(['--help'], standalone_mode=False)\n"
        "except SystemExit:\n"
        "    pass\n"
        "bad = [m for m in ('pydantic', 'sqlite3', 'quantilica.runner.ledger',\n"
        "                   'quantilica.runner.ledgerapi') if m in sys.modules]\n"
        "print('BAD', bad)\n"
    )
    assert result.returncode == 0, result.stderr
    assert "BAD []" in result.stdout


def test_help_lists_the_commands() -> None:
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    for name in ("run", "status", "units"):
        assert name in result.output


def test_entry_point_is_declared() -> None:
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    points = data["project"]["entry-points"]["quantilica.commands"]
    assert points == {"runner": "quantilica.runner.cli:app"}


# --- run -----------------------------------------------------------------------------


class FakeRun:
    """Troca ``run_source``: guarda as opções e grava um resumo como a rodada gravaria."""

    def __init__(self, folders: Folders, code: exitcodes.ExitCode) -> None:
        self.folders = folders
        self.code = code
        self.calls: list[tuple[str, RunOptions | None]] = []

    def __call__(
        self, cfg: Any, fonte: str, *, opts: RunOptions | None = None, **_: Any
    ):
        self.calls.append((fonte, opts))
        summary = Summary(
            run_uid="uid-1",
            fonte=fonte,
            host_id="h",
            geracao=None,
            runner="0",
            papeis=["coletar"],
            resultado=str(exitcodes.result_of(self.code)),
            exit_code=int(self.code),
            iniciada_em="2026-01-01T00:00:00Z",
            terminada_em="2026-01-01T00:01:00Z",
            etapas={
                "preparo": {"estado": "ok", "segundos": 0.5},
                "coleta": {"estado": "pulada", "motivo": "fila"},
            },
        )
        record(self.folders, summary)
        return self.code


@pytest.fixture
def fake_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeRun:
    folders = Folders.from_config(make_cfg(tmp_path))
    fake = FakeRun(folders, exitcodes.ExitCode.PARTIAL)
    monkeypatch.setattr(run_module, "run_source", fake)
    return fake


def test_run_passes_options_and_exit_code(tmp_path: Path, fake_run: FakeRun) -> None:
    config = write_config(tmp_path)
    result = runner.invoke(
        app,
        [
            "run", "rtn", "--config", str(config), "--reconstruir",
            "--confirmar-reconstrucao", "--plano", "desligado", "--manter-plano",
            "--nao-retomar", "--sem-geracao",
        ],
    )  # fmt: skip
    assert result.exit_code == 3
    ((fonte, opts),) = fake_run.calls
    assert fonte == "rtn"
    assert opts == RunOptions(
        reconstruir=True,
        confirmar_reconstrucao=True,
        plano="desligado",
        manter_plano=True,
        sem_geracao=True,
        nao_retomar=True,
        config_path=config,
    )


def test_run_prints_stage_lines_and_final_line(
    tmp_path: Path, fake_run: FakeRun
) -> None:
    config = write_config(tmp_path)
    result = runner.invoke(app, ["run", "rtn", "--config", str(config)])
    lines = result.output.splitlines()
    assert "preparo: ok (0.5s)" in lines
    assert "coleta: pulada: fila" in lines
    assert any(
        line.startswith("rodada uid-1: parcial (saída 3); resumo em ") for line in lines
    )
    assert fake_run.calls[0][1] == RunOptions(config_path=config)


def test_run_json_prints_only_the_summary(tmp_path: Path, fake_run: FakeRun) -> None:
    config = write_config(tmp_path)
    result = runner.invoke(app, ["run", "rtn", "--config", str(config), "--json"])
    data = json.loads(result.output)
    assert data["run_uid"] == "uid-1"
    assert data["resultado"] == "parcial"


def test_a_resumed_round_prints_the_summary_it_rewrote(
    tmp_path: Path, fake_run: FakeRun
) -> None:
    config = write_config(tmp_path)
    runner.invoke(app, ["run", "rtn", "--config", str(config)])
    # a retomada reaproveita o run_uid e regrava o mesmo arquivo
    result = runner.invoke(app, ["run", "rtn", "--config", str(config), "--json"])
    assert json.loads(result.output)["run_uid"] == "uid-1"
    text = runner.invoke(app, ["run", "rtn", "--config", str(config)])
    assert "rodada sem resumo" not in text.output


def test_run_uses_the_config_environment_variable(
    tmp_path: Path, fake_run: FakeRun, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = write_config(tmp_path)
    monkeypatch.setenv("QUANTILICA_RUNNER_CONFIG", str(config))
    runner.invoke(app, ["run", "rtn"])
    assert fake_run.calls[0][1] is not None
    assert fake_run.calls[0][1].config_path == config


def test_run_rejects_an_unknown_plan_mode(tmp_path: Path, fake_run: FakeRun) -> None:
    config = write_config(tmp_path)
    result = runner.invoke(app, ["run", "rtn", "--config", str(config), "--plano", "x"])
    assert result.exit_code == 2
    assert fake_run.calls == []


def test_run_with_a_missing_config_exits_78(tmp_path: Path) -> None:
    result = runner.invoke(app, ["run", "rtn", "--config", str(tmp_path / "nao.toml")])
    assert result.exit_code == 78


def test_run_with_an_unknown_source_exits_78(tmp_path: Path) -> None:
    config = write_config(tmp_path)
    result = runner.invoke(
        app, ["run", "fonte-que-nao-existe", "--config", str(config)]
    )
    assert result.exit_code == 78


def test_exit_codes_reach_the_process(tmp_path: Path) -> None:
    config = write_config(tmp_path)
    base = [sys.executable, "-c", "from quantilica.runner.cli import app; app()"]
    unknown = subprocess.run(
        [*base, "run", "nenhuma", "--config", str(config)],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert unknown.returncode == 78
    bad_plan = subprocess.run(
        [*base, "run", "rtn", "--config", str(config), "--plano", "x"],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert bad_plan.returncode == 2
    status = subprocess.run(
        [*base, "status", "--sem-geracao", "--config", str(config)],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert status.returncode == 0, status.stderr
    assert "rtn" in status.stdout


# --- units ---------------------------------------------------------------------------


def test_units_writes_the_files_and_lists_them(tmp_path: Path) -> None:
    config = write_config(tmp_path)
    dest = tmp_path / "unidades"
    result = runner.invoke(
        app,
        ["units", "--destino", str(dest), "--config", str(config),
         "--executavel", "/opt/q/bin/quantilica"],
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    listed = result.output.split()
    assert str(dest / "quantilica-runner@.service") in listed
    assert (dest / "quantilica-runner@rtn.timer").exists()
    template = (dest / "quantilica-runner@.service").read_text(encoding="utf-8")
    assert "/opt/q/bin/quantilica" in template
    assert str(config) in template


def test_units_requires_the_destination(tmp_path: Path) -> None:
    config = write_config(tmp_path)
    result = runner.invoke(app, ["units", "--config", str(config)])
    assert result.exit_code == 2


def test_units_with_a_bad_config_exits_78(tmp_path: Path) -> None:
    result = runner.invoke(
        app,
        ["units", "--destino", str(tmp_path / "u"), "--config", str(tmp_path / "x")],
    )
    assert result.exit_code == 78


def test_units_refuses_to_overwrite_a_foreign_file(tmp_path: Path) -> None:
    config = write_config(tmp_path)
    dest = tmp_path / "unidades"
    dest.mkdir()
    (dest / "quantilica-runner@.service").write_text("meu\n", encoding="utf-8")
    result = runner.invoke(
        app, ["units", "--destino", str(dest), "--config", str(config)]
    )
    assert result.exit_code == 78


# --- módulos opcionais -----------------------------------------------------------------


def test_optional_modules_are_registered_only_when_present(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import typer

    import quantilica.runner.cli as cli

    package = tmp_path / "optpkg"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "ok.py").write_text(
        "def register(app):\n"
        "    @app.command('extra')\n"
        "    def extra():\n"
        "        print('extra')\n",
        encoding="utf-8",
    )
    (package / "broken.py").write_text(
        "import modulo_que_nao_existe\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    local = typer.Typer()
    monkeypatch.setattr(cli, "app", local)
    monkeypatch.setattr(cli, "OPTIONAL_MODULES", ("optpkg.absent", "optpkg.ok"))
    cli._register_optional()
    assert [c.name or c.callback.__name__ for c in local.registered_commands] == [
        "extra"
    ]
    monkeypatch.setattr(cli, "OPTIONAL_MODULES", ("optpkg.broken",))
    with pytest.raises(ModuleNotFoundError, match="modulo_que_nao_existe"):
        cli._register_optional()


def test_stage_line_shows_the_detail() -> None:
    from quantilica.runner.cli import _stage_line

    line = _stage_line(
        "conversao",
        {"estado": "falhou", "segundos": 1.0, "detalhe": "1 arquivo ausente"},
    )
    assert line == "conversao: falhou (1.0s) - 1 arquivo ausente"
