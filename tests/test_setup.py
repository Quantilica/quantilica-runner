"""``setup``: sem perguntas, com perguntas, pré-requisitos injetados e avisos."""

from __future__ import annotations

import errno
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

import quantilica.runner.cli_setup as cli_setup
from quantilica.runner import paths
from quantilica.runner.cli import app
from quantilica.runner.config import RunnerConfig, load_config
from quantilica.runner.setup import (
    SetupOptions,
    SetupServices,
    parse_uv_version,
    run_setup,
)
from quantilica.runner.sources import (
    known_sources,
    personal_data_sources,
    restricted_sources,
)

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


RESTRICTED = sorted(restricted_sources())[0]


class World:
    """Serviços falsos e o registro do que foi chamado."""

    def __init__(
        self,
        tmp_path: Path,
        *,
        tools: Sequence[str] = ("uv", "7zz"),
        uv_version: str = "uv 0.13.14",
        linger: str = "Linger=yes",
        systemd_code: int = 0,
        free: int | None = 500 * 10**9,
        answers: list[str] | None = None,
        update_code: int = 0,
    ) -> None:
        self.tmp = tmp_path
        self.tools = set(tools)
        self.uv_version = uv_version
        self.linger = linger
        self.systemd_code = systemd_code
        self.free = free
        self.commands: list[list[str]] = []
        self.lines: list[str] = []
        self.questions: list[str] = []
        self.updates: list[RunnerConfig] = []
        self.update_code = update_code
        self.replies = list(answers) if answers is not None else None

    def which(self, name: str) -> str | None:
        return f"/fake/{name}" if name in self.tools else None

    def readonly(self, command: Sequence[str]) -> tuple[int, str]:
        self.commands.append(list(command))
        if command[-1] == "--version":
            return 0, self.uv_version
        if command[0] == "loginctl":
            return 0, self.linger
        if command[0] == "systemctl":
            return self.systemd_code, ""
        return 127, ""

    def ask(self, question: str, default: str) -> str:
        assert self.replies is not None
        self.questions.append(question)
        return self.replies.pop(0) if self.replies else default

    def update(self, cfg: RunnerConfig) -> tuple[int, str]:
        self.updates.append(cfg)
        return self.update_code, "geração montada" if not self.update_code else "falhou"

    def services(self) -> SetupServices:
        return SetupServices(
            which=self.which,
            run_readonly=self.readonly,
            free_bytes=lambda _p: self.free,
            cpu_count=lambda: 4,
            memory_total=lambda: 8 * 10**9,
            environ={},
            out=self.lines.append,
            ask=self.ask if self.replies is not None else None,
            new_host_id=lambda: "a3f9c21b",
            update=self.update,
        )

    @property
    def text(self) -> str:
        return "\n".join(self.lines)

    def options(self, **kw: Any) -> SetupOptions:
        base: dict[str, Any] = {
            "pasta": str(self.tmp / "dados"),
            "fontes": ["rtn"],
            "papeis": ["rtn=coletar,converter"],
            "unidades_dir": self.tmp / "unidades",
            "config_path": self.tmp / "runner.toml",
        }
        base.update(kw)
        return SetupOptions(**base)


@pytest.fixture
def world(tmp_path: Path) -> World:
    return World(tmp_path)


# --- sem perguntas ----------------------------------------------------------------


def test_everything_by_option_asks_nothing_and_writes_the_config(world: World) -> None:
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 0, outcome.message
    cfg = load_config(world.tmp / "runner.toml", known_sources=known_sources())
    assert cfg.host.id == "a3f9c21b"
    assert cfg.host.id_explicit
    assert cfg.fontes["rtn"].papel == ("coletar", "converter")
    assert cfg.dados.pasta == world.tmp / "dados"
    assert cfg.limites.timeout == 6 * 3600
    assert len(world.updates) == 1
    assert (world.tmp / "unidades" / "quantilica-runner@rtn.timer").is_file()


def test_the_config_has_explicit_machine_values(world: World) -> None:
    run_setup(world.options(), world.services())
    cfg = load_config(world.tmp / "runner.toml", known_sources=known_sources())
    assert cfg.limites.slots == {"heavy-io": 1, "cpu-analysis": 1, "network-light": 2}
    text = (world.tmp / "runner.toml").read_text(encoding="utf-8")
    assert "[limites.slots]" in text


def test_index_and_python_options_reach_the_config(world: World) -> None:
    opts = world.options(
        indice_quantilica="file:///x/q/simple/",
        indice_base="file:///x/b/simple/",
        python="3.13",
    )
    assert run_setup(opts, world.services()).exit_code == 0
    cfg = load_config(world.tmp / "runner.toml", known_sources=known_sources())
    assert cfg.indice.quantilica == "file:///x/q/simple/"
    assert cfg.indice.base == "file:///x/b/simple/"
    assert cfg.indice.python == "3.13"


def test_first_generation_runs_through_the_update_hook(world: World) -> None:
    run_setup(world.options(), world.services())
    assert [list(c.fontes) for c in world.updates] == [["rtn"]]
    assert "geração montada" in world.text


def test_a_failed_generation_returns_its_exit_code(world: World) -> None:
    world.update_code = 1
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 1
    assert "falhou" in outcome.message


def test_skip_options(world: World) -> None:
    opts = world.options(sem_geracao=True, sem_unidades=True)
    assert run_setup(opts, world.services()).exit_code == 0
    assert world.updates == []
    assert not (world.tmp / "unidades").exists()
    assert not any(c[0] in {"loginctl", "systemctl"} for c in world.commands)


def test_unit_files_go_to_the_given_folder_and_commands_are_only_printed(
    world: World,
) -> None:
    run_setup(world.options(), world.services())
    assert "systemctl --user enable --now quantilica-runner@rtn.timer" in world.text
    assert "systemctl --user daemon-reload" in world.text


# --- sem ledger e sem systemctl ---------------------------------------------------


def test_never_calls_systemctl_beyond_the_readonly_check(world: World) -> None:
    run_setup(world.options(), world.services())
    systemctl = [c for c in world.commands if c[0] == "systemctl"]
    assert systemctl == [["systemctl", "--user", "show-environment"]]


def test_does_not_open_the_ledger(world: World) -> None:
    run_setup(world.options(), world.services())
    ledger = world.tmp / "dados" / "ledger"
    assert ledger.is_dir()
    assert list(ledger.iterdir()) == []


def test_setup_modules_import_without_the_ledger() -> None:
    code = (
        "import sys\n"
        "import quantilica.runner.setup, quantilica.runner.cli_setup\n"
        "bad = [m for m in ('pydantic', 'sqlite3', 'quantilica.runner.ledger',\n"
        "                   'quantilica.runner.ledgerapi') if m in sys.modules]\n"
        "print('BAD', bad)\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    assert "BAD []" in done.stdout


# --- perguntas e exit 20 ----------------------------------------------------------


def test_missing_answers_without_a_terminal_exit_20_listing_them(world: World) -> None:
    opts = world.options(fontes=[], papeis=[])
    outcome = run_setup(opts, world.services())
    assert outcome.exit_code == 20
    assert "--fonte" in outcome.message
    assert not (world.tmp / "runner.toml").exists()
    assert world.updates == []


def test_missing_role_and_restricted_acceptance_are_listed(world: World) -> None:
    opts = world.options(fontes=["rtn", RESTRICTED], papeis=[])
    outcome = run_setup(opts, world.services())
    assert outcome.exit_code == 20
    assert "papel de rtn" in outcome.message
    assert f"--aceito-restricao {RESTRICTED}" in outcome.message


def test_with_a_terminal_only_what_is_missing_is_asked(tmp_path: Path) -> None:
    world = World(tmp_path, answers=["s"])
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 0
    assert world.questions == []  # tudo veio por opção: nem a confirmação pergunta


def test_with_a_terminal_it_asks_for_sources_roles_and_confirmation(
    tmp_path: Path,
) -> None:
    world = World(tmp_path, answers=["rtn", "coletar", "s"])
    opts = world.options(fontes=[], papeis=[])
    outcome = run_setup(opts, world.services())
    assert outcome.exit_code == 0, outcome.message
    assert len(world.questions) == 3
    assert "Fontes" in world.questions[0]
    assert "Papéis de rtn" in world.questions[1]
    assert "Gravar" in world.questions[2]
    cfg = load_config(world.tmp / "runner.toml", known_sources=known_sources())
    assert cfg.fontes["rtn"].papel == ("coletar",)


def test_with_a_terminal_a_refused_confirmation_writes_nothing(tmp_path: Path) -> None:
    world = World(tmp_path, answers=["rtn", "coletar", "n"])
    outcome = run_setup(world.options(fontes=[], papeis=[]), world.services())
    assert outcome.exit_code == 20
    assert not (world.tmp / "runner.toml").exists()
    assert world.updates == []


def test_restricted_source_needs_acceptance(world: World) -> None:
    opts = world.options(fontes=[RESTRICTED], papeis=[f"{RESTRICTED}=coletar"])
    assert run_setup(opts, world.services()).exit_code == 20
    opts.aceitas = [RESTRICTED]
    assert run_setup(opts, world.services()).exit_code == 0
    cfg = load_config(
        world.tmp / "runner.toml",
        known_sources=known_sources(),
        restricted_sources=restricted_sources(),
    )
    assert cfg.fontes[RESTRICTED].aceite_restricao


def test_restricted_source_declined_with_a_terminal_fails(tmp_path: Path) -> None:
    world = World(tmp_path, answers=["n"])
    opts = world.options(fontes=[RESTRICTED], papeis=[f"{RESTRICTED}=coletar"])
    outcome = run_setup(opts, world.services())
    assert outcome.exit_code == 1
    assert "sem aceite" in outcome.message


def test_unknown_source_and_bad_role_are_usage_errors(world: World) -> None:
    assert (
        run_setup(world.options(fontes=["nao-existe"]), world.services()).exit_code == 2
    )
    assert (
        run_setup(world.options(papeis=["rtn=voar"]), world.services()).exit_code == 2
    )
    assert run_setup(world.options(papeis=["rtn"]), world.services()).exit_code == 2


def test_bad_index_is_a_usage_error_and_writes_nothing(world: World) -> None:
    opts = world.options(indice_base="http://exemplo.invalido/simple/")
    assert run_setup(opts, world.services()).exit_code == 2
    assert not (world.tmp / "runner.toml").exists()


# --- runner.toml existente --------------------------------------------------------


def test_existing_config_is_kept_without_overwrite(world: World) -> None:
    run_setup(world.options(), world.services())
    before = (world.tmp / "runner.toml").read_text(encoding="utf-8")
    other = world.options(fontes=["sigtap"], papeis=["sigtap=coletar"])
    outcome = run_setup(other, World(world.tmp).services())
    assert outcome.exit_code == 0
    assert (world.tmp / "runner.toml").read_text(encoding="utf-8") == before


def test_existing_config_with_overwrite_is_replaced(world: World) -> None:
    run_setup(world.options(), world.services())
    other = world.options(
        fontes=["sigtap"], papeis=["sigtap=coletar"], sobrescrever=True
    )
    assert run_setup(other, World(world.tmp).services()).exit_code == 0
    cfg = load_config(world.tmp / "runner.toml", known_sources=known_sources())
    assert list(cfg.fontes) == ["sigtap"]


def test_invalid_existing_config_is_left_untouched(world: World) -> None:
    (world.tmp / "runner.toml").write_text("versao = 9\n", encoding="utf-8")
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 1
    assert (world.tmp / "runner.toml").read_text(encoding="utf-8") == "versao = 9\n"


# --- pré-requisitos ---------------------------------------------------------------


def test_missing_prerequisites_are_all_listed_and_nothing_is_written(
    tmp_path: Path,
) -> None:
    world = World(tmp_path, tools=(), linger="Linger=no", systemd_code=1)
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 1
    for name in ("uv", "7z", "systemd de usuário"):
        assert name in outcome.message
    assert not (world.tmp / "runner.toml").exists()
    assert not (world.tmp / "dados").exists()


def test_linger_off_is_only_a_warning(tmp_path: Path) -> None:
    world = World(tmp_path, linger="Linger=no")
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 0
    assert "aviso" in world.text and "enable-linger" in world.text


def test_old_uv_is_refused(tmp_path: Path) -> None:
    world = World(tmp_path, uv_version="uv 0.8.22")
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 1
    assert "uv" in outcome.message


def test_any_of_the_7z_names_serves(tmp_path: Path) -> None:
    for name in ("7z", "7zz", "7za"):
        world = World(tmp_path / name, tools=("uv", name))
        (tmp_path / name).mkdir()
        assert run_setup(world.options(), world.services()).exit_code == 0


def test_without_units_the_systemd_checks_are_skipped(tmp_path: Path) -> None:
    world = World(tmp_path, linger="Linger=no", systemd_code=1)
    outcome = run_setup(world.options(sem_unidades=True), world.services())
    assert outcome.exit_code == 0


def test_rclone_is_required_only_with_a_replica(tmp_path: Path) -> None:
    from quantilica.runner.setup import check_prerequisites

    world = World(tmp_path)
    found = check_prerequisites(world.services(), units=False, replica=True)
    assert [i.name for i in found if not i.ok] == ["rclone"]
    found = check_prerequisites(world.services(), units=False, replica=False)
    assert all(i.ok for i in found)


def test_low_disk_space_is_refused_and_tight_space_warns(tmp_path: Path) -> None:
    world = World(tmp_path, free=1 * 10**9)
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 1
    assert "espaço livre" in outcome.message
    world = World(tmp_path / "b", free=8 * 10**9)
    (tmp_path / "b").mkdir()
    assert run_setup(world.options(), world.services()).exit_code == 0
    assert "[Aviso] espaço livre" in world.text


def test_hardlink_failure_refuses_and_writes_no_config(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*_a: Any, **_k: Any) -> None:
        raise OSError(errno.EXDEV, "cross-device")

    monkeypatch.setattr(paths.os, "link", refuse)
    outcome = run_setup(world.options(), world.services())
    assert outcome.exit_code == 1
    assert "ligações" in outcome.message
    assert not (world.tmp / "runner.toml").exists()
    assert world.updates == []


def test_parse_uv_version() -> None:
    assert parse_uv_version("uv 0.13.14 (abc 2026-01-01)") == (0, 13, 14)
    assert parse_uv_version("nada") is None


# --- tabela de custo e aviso da primeira carga ------------------------------------


def test_cost_table_and_first_load_warning(world: World) -> None:
    opts = world.options(
        fontes=["rtn", "pdet"], papeis=["rtn=coletar", "pdet=coletar,converter"]
    )
    run_setup(opts, world.services())
    assert "Custo de reconstruir cada fonte" in world.text
    assert "rtn" in world.text and "não medido" in world.text
    assert "12h39" in world.text
    assert "Aviso da primeira carga" in world.text
    assert "6h" in world.text


def test_no_warning_when_every_source_is_measured(world: World) -> None:
    opts = world.options(fontes=["pdet"], papeis=["pdet=coletar,converter"])
    run_setup(opts, world.services())
    assert "Aviso da primeira carga" not in world.text


# --- aviso de dados pessoais ------------------------------------------------------

NOTICE = "Aviso sobre dados pessoais"


def test_personal_data_notice_lists_the_chosen_sources_and_keeps_exit_code(
    world: World, tmp_path: Path
) -> None:
    clean = run_setup(world.options(), world.services())
    other = World(tmp_path / "outro")
    opts = other.options(
        fontes=["tse", "pgfn", "rtn"],
        papeis=["tse=coletar", "pgfn=coletar", "rtn=coletar"],
    )
    marked = run_setup(opts, other.services())
    assert marked.exit_code == clean.exit_code == 0
    assert NOTICE not in world.text
    assert NOTICE in other.text
    assert "as fontes pgfn, tse trazem" in other.text
    assert "LGPD" in other.text and "redistribuição" in other.text
    assert other.questions == []


def test_personal_data_notice_does_not_ask_in_the_interactive_mode(
    tmp_path: Path,
) -> None:
    world = World(tmp_path, answers=["tse", "coletar", "s"])
    outcome = run_setup(world.options(fontes=[], papeis=[]), world.services())
    assert outcome.exit_code == 0, outcome.message
    assert NOTICE in world.text
    assert len(world.questions) == 3  # fontes, papéis e a confirmação; o aviso não


def test_restricted_acceptance_is_independent_of_the_personal_data_notice(
    world: World,
) -> None:
    assert RESTRICTED not in personal_data_sources()
    opts = world.options(fontes=[RESTRICTED], papeis=[f"{RESTRICTED}=coletar"])
    assert run_setup(opts, world.services()).exit_code == 20
    assert NOTICE not in world.text
    opts.aceitas = [RESTRICTED]
    assert run_setup(opts, world.services()).exit_code == 0
    assert NOTICE not in world.text


def test_personal_data_source_asks_no_acceptance(world: World) -> None:
    opts = world.options(fontes=["tse"], papeis=["tse=coletar"])
    assert run_setup(opts, world.services()).exit_code == 0
    cfg = load_config(world.tmp / "runner.toml", known_sources=known_sources())
    assert not cfg.fontes["tse"].aceite_restricao


# --- comando ----------------------------------------------------------------------


def test_command_runs_with_injected_services(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_setup, "build_services", world.services)
    result = runner.invoke(
        app,
        [
            "setup",
            "--pasta",
            str(world.tmp / "dados"),
            "--fonte",
            "rtn",
            "--papel",
            "rtn=coletar",
            "--unidades-dir",
            str(world.tmp / "unidades"),
            "--config",
            str(world.tmp / "runner.toml"),
        ],
    )
    assert result.exit_code == 0, result.output
    assert (world.tmp / "runner.toml").is_file()


def test_command_exit_20_without_a_terminal(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_setup, "build_services", world.services)
    result = runner.invoke(
        app,
        [
            "setup",
            "--config",
            str(world.tmp / "runner.toml"),
            "--pasta",
            str(world.tmp / "dados"),
        ],
    )
    assert result.exit_code == 20
    assert "--fonte" in result.output


def test_help_lists_setup_with_its_options() -> None:
    result = runner.invoke(app, ["setup", "--help"])
    assert result.exit_code == 0
    for option in (
        "--pasta", "--fonte", "--papel", "--aceito-restricao", "--indice-quantilica",
        "--indice-base", "--python", "--sem-geracao", "--sem-unidades",
        "--unidades-dir", "--sobrescrever", "--sim", "--config",
    ):  # fmt: skip
        assert option in result.output


def test_repeated_setup_with_a_generation_in_use_does_not_update(world: World) -> None:
    opts = world.options(sem_unidades=True, sem_geracao=True)
    assert run_setup(opts, world.services()).exit_code == 0
    geracoes = world.tmp / "dados" / "geracoes"
    gen = geracoes / "20260101T000000-aaaaaaaa"
    gen.mkdir(parents=True)
    (geracoes / "atual").symlink_to(gen.name)
    again = world.options(sem_unidades=True)
    assert run_setup(again, world.services()).exit_code == 0
    assert world.updates == []
    assert "quantilica runner update" in world.text
