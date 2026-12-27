"""Leitura dos contratos de dentro da geração e a comparação com o último build."""

from __future__ import annotations

import json
import subprocess
import sys
import zipfile
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
from support.index_world import build_wheel

from quantilica.runner.build import (
    BuildState,
    BuildStateError,
    load_build_state,
    write_json_atomic,
)
from quantilica.runner.contract_diff import ContractSnapshot
from quantilica.runner.generations import contracts
from quantilica.runner.generations.contracts import (
    CommandResult,
    ProbeError,
    clean_environment,
    contracts_json,
    diff_contracts,
    previous_contracts,
    read_contracts,
    read_ledger_schema,
    run_command,
    run_probe,
    snapshots_of,
)
from quantilica.runner.paths import Folders

CONVERTER_CODE = "class _C:\n    contract_version = {v}\nconv = _C()\n"


def toml(version: int | None, ds: str = "ds1") -> str:
    extra = "" if version is None else f"contract_version = {version}\n"
    return f'[dataset]\nid = "{ds}"\n{extra}'


def make_venv(root: Path) -> Path:
    """Ambiente de verdade, sem pip e sem rede: serve para o ``-I`` e o ``find_spec``."""
    venv = root / "venv"
    subprocess.run(
        [sys.executable, "-m", "venv", "--without-pip", str(venv)],
        check=True,
        capture_output=True,
    )
    return venv


def site_packages(venv: Path) -> Path:
    (found,) = (venv / "lib").glob("python*/site-packages")
    return found


def install_wheel(venv: Path, wheel: Path) -> None:
    """Instalar um wheel puro é extraí-lo em ``site-packages``."""
    with zipfile.ZipFile(wheel) as archive:
        archive.extractall(site_packages(venv))


def python_of(venv: Path) -> Path:
    return venv / "bin" / "python"


def wheel_for(
    root: Path,
    name: str,
    *,
    ep: str | None = "conv",
    version_attr: str | int | None = 2,
    datasets: Mapping[str, str] | None = None,
    source: str = "fk",
    code: str | None = None,
) -> Path:
    module = name.replace("-", "_")
    body = code
    if body is None:
        body = (
            "conv = object()\n"
            if version_attr is None
            else CONVERTER_CODE.format(v=repr(version_attr))
        )
    return build_wheel(
        root / "wheels",
        name,
        "0.7.1",
        entry_points={"quantilica.lake": {source: f"{module}:{ep}"}} if ep else None,
        contracts=datasets or {},
        files={f"{module}/__init__.py": body},
    )


# --- a sonda, dentro de ambientes de verdade ------------------------------------------


def test_probe_reads_converter_datasets_package_and_version_from_a_wheel(
    tmp_path: Path,
) -> None:
    venv = make_venv(tmp_path)
    install_wheel(
        venv,
        wheel_for(tmp_path, "fk-fetcher", datasets={"ds1": toml(3), "ds2": toml(1)}),
    )
    entries = read_contracts(python_of(venv), env={})
    assert set(entries) == {"fk"}
    entry = entries["fk"]
    assert entry.conversor == 2
    assert dict(entry.datasets) == {"ds1": 3, "ds2": 1}
    assert (entry.pacote, entry.versao, entry.erro) == ("fk-fetcher", "0.7.1", None)
    assert contracts_json(entries) == {
        "fk": {
            "conversor": 2,
            "datasets": {"ds1": 3, "ds2": 1},
            "pacote": "fk-fetcher",
            "versao": "0.7.1",
        }
    }


def test_probe_finds_datasets_of_an_editable_install(tmp_path: Path) -> None:
    """Em instalação editável a lista de arquivos da distribuição só tem o ``.pth``."""
    venv = make_venv(tmp_path)
    src = tmp_path / "fonte" / "src"
    (src / "fk_edit" / "contratos").mkdir(parents=True)
    (src / "fk_edit" / "__init__.py").write_text(CONVERTER_CODE.format(v=5))
    (src / "fk_edit" / "contratos" / "dsx.columns.toml").write_text(toml(4, "dsx"))
    site = site_packages(venv)
    (site / "fk_edit.pth").write_text(f"{src}\n")
    info = site / "fk_edit-0.1.0.dist-info"
    info.mkdir()
    (info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: fk-edit\nVersion: 0.1.0\n"
    )
    (info / "entry_points.txt").write_text("[quantilica.lake]\nfk = fk_edit:conv\n")
    (info / "RECORD").write_text("fk_edit.pth,,\nfk_edit-0.1.0.dist-info/RECORD,,\n")
    (info / "direct_url.json").write_text(
        json.dumps({"url": src.as_uri(), "dir_info": {"editable": True}})
    )
    entry = read_contracts(python_of(venv), env={})["fk"]
    assert (entry.conversor, dict(entry.datasets)) == (5, {"dsx": 4})
    assert (entry.pacote, entry.versao) == ("fk-edit", "0.1.0")
    probe_files = subprocess.run(
        [
            str(python_of(venv)),
            "-I",
            "-c",
            "from importlib import metadata as m;"
            "print(sorted(str(f) for f in m.distribution('fk-edit').files))",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert "contratos" not in probe_files


def test_probe_without_declared_version_and_datasets_without_version(
    tmp_path: Path,
) -> None:
    venv = make_venv(tmp_path)
    install_wheel(
        venv,
        wheel_for(
            tmp_path, "fk-fetcher", version_attr=None, datasets={"ds1": toml(None)}
        ),
    )
    entry = read_contracts(python_of(venv), env={})["fk"]
    assert entry.conversor is None
    assert dict(entry.datasets) == {}
    assert entry.erro is None


@pytest.mark.parametrize("declared", [0, -1, "2", True, 1.5])
def test_probe_ignores_an_invalid_declared_version(
    tmp_path: Path, declared: object
) -> None:
    venv = make_venv(tmp_path)
    install_wheel(venv, wheel_for(tmp_path, "fk-fetcher", version_attr=declared))  # type: ignore[arg-type]
    assert read_contracts(python_of(venv), env={})["fk"].conversor is None


def test_probe_reports_an_entry_point_that_does_not_load(tmp_path: Path) -> None:
    venv = make_venv(tmp_path)
    install_wheel(
        venv,
        wheel_for(
            tmp_path,
            "fk-fetcher",
            code="raise RuntimeError('quebrou ao importar')\n",
            datasets={"ds1": toml(2)},
        ),
    )
    entry = read_contracts(python_of(venv), env={})["fk"]
    assert entry.conversor is None
    assert entry.erro is not None and "quebrou ao importar" in entry.erro
    assert dict(entry.datasets) == {"ds1": 2}


def test_probe_reports_a_missing_attribute(tmp_path: Path) -> None:
    venv = make_venv(tmp_path)
    install_wheel(venv, wheel_for(tmp_path, "fk-fetcher", ep="nao_existe"))
    assert read_contracts(python_of(venv), env={})["fk"].erro is not None


def test_probe_runs_isolated_and_from_a_copy(tmp_path: Path) -> None:
    venv = make_venv(tmp_path)
    seen: list[tuple[Sequence[str], Mapping[str, str], Path]] = []

    def spy(
        argv: Sequence[str],
        env: Mapping[str, str],
        cwd: Path,
        timeout: float,
        kill_after: float,
    ) -> CommandResult:
        seen.append((argv, env, cwd))
        return run_command(argv, env, cwd, timeout, kill_after)

    read_contracts(
        python_of(venv),
        env={"PYTHONPATH": "/nao/deve/chegar", "VIRTUAL_ENV": "/x", "PATH": "/usr/bin"},
        runner=spy,
    )
    ((argv, env, cwd),) = seen
    assert argv[1] == "-I"
    assert Path(argv[2]).name == "_contracts_probe.py"
    assert Path(argv[2]).parent == cwd
    assert cwd != contracts.probe_path().parent
    assert "PYTHONPATH" not in env and "VIRTUAL_ENV" not in env
    assert not cwd.exists()  # o temporário é apagado


def test_ledger_schema_is_none_when_the_runner_has_no_module(tmp_path: Path) -> None:
    venv = make_venv(tmp_path)
    assert read_ledger_schema(python_of(venv), env={}) is None


def test_ledger_schema_comes_from_the_generations_own_runner(tmp_path: Path) -> None:
    venv = make_venv(tmp_path)
    site = site_packages(venv)
    (site / "quantilica" / "runner" / "ledger").mkdir(parents=True)
    (site / "quantilica" / "runner" / "ledger" / "schema.py").write_text(
        "SCHEMA_VERSION = 7\n"
    )
    assert read_ledger_schema(python_of(venv), env={}) == 7


def fake(result: CommandResult):  # noqa: ANN201
    def runner(*args: object) -> CommandResult:
        return result

    return runner


@pytest.mark.parametrize(
    ("result", "text"),
    [
        (CommandResult(0, "isto não é json"), "não é JSON"),
        (CommandResult(3, "", "explodiu"), "saiu com 3: explodiu"),
        (CommandResult(-15, "", "", timed_out=True), "foi encerrada"),
        (CommandResult(0, "[]"), "não é um objeto"),
    ],
)
def test_probe_failures_are_reported(result: CommandResult, text: str) -> None:
    with pytest.raises(ProbeError, match=text):
        read_contracts(Path("/x/python"), env={}, runner=fake(result))


def test_run_probe_passes_the_mode() -> None:
    calls: list[Sequence[str]] = []

    def runner(argv: Sequence[str], *rest: object) -> CommandResult:
        calls.append(argv)
        return CommandResult(0, "{}")

    run_probe(Path("/x/python"), mode="ledger", env={}, runner=runner)  # type: ignore[arg-type]
    assert calls[0][-1] == "ledger"


# --- execução de comandos --------------------------------------------------------------


def test_clean_environment_drops_the_operators_python() -> None:
    env = clean_environment(
        {
            "PYTHONPATH": "a",
            "PYTHONHOME": "b",
            "VIRTUAL_ENV": "c",
            "UV_PROJECT_ENVIRONMENT": "d",
            "PATH": "/usr/bin",
            "TERM": "xterm",
        }
    )
    assert env == {
        "PATH": "/usr/bin",
        "NO_COLOR": "1",
        "TERM": "dumb",
        "LANG": "C.UTF-8",
    }
    assert clean_environment({"LANG": "pt_BR.UTF-8"})["LANG"] == "pt_BR.UTF-8"


def test_run_command_closes_stdin_and_uses_the_given_cwd(tmp_path: Path) -> None:
    code = "import os,sys; print(repr(sys.stdin.read()), os.getcwd())"
    result = run_command([sys.executable, "-c", code], {}, tmp_path, 60, 5)
    assert result.returncode == 0 and not result.timed_out
    assert result.stdout.split() == ["''", str(tmp_path.resolve())]


def test_run_command_missing_program_is_a_result_not_an_exception(
    tmp_path: Path,
) -> None:
    result = run_command([str(tmp_path / "nao-existe")], {}, tmp_path, 5, 1)
    assert result.returncode == 127 and "não consegui executar" in result.stderr


@pytest.mark.parametrize("ignore_term", [False, True])
def test_run_command_ends_a_child_that_overruns(
    tmp_path: Path, ignore_term: bool
) -> None:
    code = (
        "import signal,time\n"
        + ("signal.signal(signal.SIGTERM, signal.SIG_IGN)\n" if ignore_term else "")
        + "time.sleep(120)\n"
    )
    result = run_command([sys.executable, "-c", code], {}, tmp_path, 3, 2)
    assert result.timed_out
    assert result.returncode != 0


# --- comparação ------------------------------------------------------------------------


def snap(conversor: int | None, **datasets: int) -> ContractSnapshot:
    return ContractSnapshot(conversor, datasets)


def test_converter_version_is_the_only_one_that_counts_when_both_declare() -> None:
    found = diff_contracts(
        {"pdet": snap(2, a=1), "rtn": snap(4, a=1)},
        {"pdet": snap(3, a=9), "rtn": snap(4, a=9)},
    )
    assert [r.source for r in found] == ["pdet"]
    assert found[0].changes == ("contrato 2 -> 3",)


def test_datasets_are_the_fallback_when_either_side_does_not_declare() -> None:
    found = diff_contracts(
        {"a": snap(None, ds1=2), "b": snap(None, ds1=2), "c": snap(None, ds1=2)},
        {"a": snap(None, ds1=3), "b": snap(None, ds1=2), "c": snap(1, ds1=2)},
    )
    assert [r.source for r in found] == ["a"]
    assert found[0].changes == ("datasets: ds1 2 -> 3",)


def test_a_new_or_removed_dataset_counts() -> None:
    found = diff_contracts(
        {"a": snap(None, ds1=1), "b": snap(None, ds1=1, ds2=1)},
        {"a": snap(None, ds1=1, ds2=1), "b": snap(None, ds1=1)},
    )
    assert [r.source for r in found] == ["a", "b"]
    assert found[0].changes == ("datasets: ds2 novo -> 1",)
    assert found[1].changes == ("datasets: ds2 1 -> removido",)


def test_layout_alone_asks_for_a_rebuild_and_the_request_carries_it() -> None:
    before = ContractSnapshot(2, {"a": 1}, layout=1)
    after = ContractSnapshot(2, {"a": 1}, layout=2)
    (found,) = diff_contracts({"x": before}, {"x": after})
    assert found.changes == ("layout 1 -> 2",)
    request = found.request()
    assert request.authorizes(before, after)
    assert not request.authorizes(before, ContractSnapshot(2, {"a": 1}, layout=3))
    assert diff_contracts({"x": before}, {"x": before}) == []


def test_new_removed_and_unlinked_sources_do_not_rebuild() -> None:
    antes = {"velha": snap(1), "fica": snap(1), "desligada": snap(1)}
    depois = {"nova": snap(1), "fica": snap(2), "desligada": snap(2)}
    assert [r.source for r in diff_contracts(antes, depois)] == [
        "desligada",
        "fica",
    ]
    only = diff_contracts(antes, depois, converters=["fica", "nova"])
    assert [r.source for r in only] == ["fica"]


def test_cost_comes_from_the_table_and_unknown_sources_are_not_measured() -> None:
    found = diff_contracts(
        {"pdet": snap(1), "fora-da-tabela": snap(1)},
        {"pdet": snap(2), "fora-da-tabela": snap(2)},
    )
    by = {r.source: r.cost for r in found}
    assert by["pdet"].measured and by["pdet"].memoria_pico_gb == 5.4
    assert not by["fora-da-tabela"].measured


def test_the_authorization_is_for_the_exact_pair() -> None:
    (rebuild,) = diff_contracts({"a": snap(1)}, {"a": snap(2)})
    request = rebuild.request(datetime(2026, 12, 27, 9, 0, tzinfo=UTC))
    assert request.origem == "contrato" and request.autorizada
    assert request.pedida_em == "2026-12-27T09:00:00Z"
    assert request.authorizes(snap(1), snap(2))
    assert not request.authorizes(snap(1), snap(3))
    assert not request.authorizes(snap(0 + 2), snap(2))


def test_snapshots_of_skips_what_it_cannot_read() -> None:
    parsed = snapshots_of(
        {
            "ok": {"conversor": 2, "datasets": {"d": 1}, "pacote": "x", "versao": "1"},
            "ruim": {"conversor": 0},
            "torto": "texto",
        }
    )
    assert set(parsed) == {"ok"}
    assert parsed["ok"].conversor == 2
    assert snapshots_of(None) == {} and snapshots_of([]) == {}


# --- o "antes": estado do último build e, na falta, a geração em uso --------------------


@pytest.fixture
def folders(tmp_path: Path) -> Folders:
    base = tmp_path / "dados"
    return Folders(
        pasta=base,
        bruto=base / "bruto",
        trabalho=base / "trabalho",
        lake=base / "lake",
        ledger=base / "ledger",
        travas=base / "travas",
        estado=base / "estado",
        geracoes=base / "geracoes",
    )


def test_previous_prefers_the_last_build_state_over_the_generation(
    folders: Folders,
) -> None:
    state = BuildState(assinatura="x", pendentes=0, snapshot=snap(5, ds1=5))
    write_json_atomic(folders.build_state("pdet"), state.to_json())
    in_use = {
        "contratos": {
            "pdet": {"conversor": 9, "datasets": {"ds1": 9}},
            "rtn": {"conversor": 2, "datasets": {"ds1": 2}},
        }
    }
    found = previous_contracts(folders, ["pdet", "rtn", "nunca"], in_use)
    assert found["pdet"].conversor == 5
    assert found["rtn"].conversor == 2
    assert "nunca" not in found
    assert load_build_state(folders, "pdet") is not None


def test_screen_and_run_agree_on_the_same_pair(folders: Folders) -> None:
    """A geração em uso já declarava 3; o último build ainda tem 2: a tela lista."""
    state = BuildState(assinatura="x", pendentes=0, snapshot=snap(2))
    write_json_atomic(folders.build_state("pdet"), state.to_json())
    in_use = {"contratos": {"pdet": {"conversor": 3, "datasets": {}}}}
    antes = previous_contracts(folders, ["pdet"], in_use)
    depois = snapshots_of({"pdet": {"conversor": 3, "datasets": {}}})
    (rebuild,) = diff_contracts(antes, depois)
    assert rebuild.changes == ("contrato 2 -> 3",)


def test_previous_ignores_an_unreadable_state_and_falls_back(
    folders: Folders,
) -> None:
    path = folders.build_state("pdet")
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"versao": 999}))
    with pytest.raises(BuildStateError):
        load_build_state(folders, "pdet")
    in_use = {"contratos": {"pdet": {"conversor": 1, "datasets": {}}}}
    assert previous_contracts(folders, ["pdet"], in_use)["pdet"].conversor == 1
    assert previous_contracts(folders, ["pdet"], None) == {}
