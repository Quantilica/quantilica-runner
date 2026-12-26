"""A geração em uso: resolução de ``atual``, leitura do ``geracao.json`` e Python."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from quantilica.runner.generations import current
from quantilica.runner.generations.current import (
    Capabilities,
    GenerationFileError,
    GenerationPythonMismatch,
    NoGeneration,
    check_python,
    read_current,
    read_generation,
    resolve_current,
)

GID = "20261226T101500-0123abcd"
OTHER = "20261225T090000-89abcdef"


def make(base: Path, gid: str = GID, **over: object) -> Path:
    folder = base / gid
    folder.mkdir(parents=True)
    data: dict[str, object] = {
        "versao": 1,
        "id": gid,
        "python": "3.12.16",
        "capacidades": {
            "check_out": True,
            "sync_from_plan": True,
            "sync_force": False,
            "summary_json": True,
        },
    }
    data.update(over)
    (folder / "geracao.json").write_text(json.dumps(data), encoding="utf-8")
    return folder


def point(base: Path, gid: str = GID) -> None:
    os.symlink(gid, base / "atual")


def test_resolve_returns_id_and_real_path(tmp_path: Path) -> None:
    folder = make(tmp_path)
    point(tmp_path)
    got = resolve_current(tmp_path)
    assert got.id == GID
    assert got.path == folder.resolve()


def test_resolve_follows_the_switch(tmp_path: Path) -> None:
    make(tmp_path)
    make(tmp_path, OTHER)
    point(tmp_path)
    assert resolve_current(tmp_path).id == GID
    os.replace(_tmp_link(tmp_path, OTHER), tmp_path / "atual")
    assert resolve_current(tmp_path).id == OTHER


def _tmp_link(base: Path, gid: str) -> Path:
    link = base / ".atual.1"
    os.symlink(gid, link)
    return link


def test_no_current_link_is_a_clear_error(tmp_path: Path) -> None:
    with pytest.raises(NoGeneration, match="não há geração em uso"):
        resolve_current(tmp_path)
    with pytest.raises(NoGeneration):
        resolve_current(tmp_path / "ausente")


def test_dangling_link_is_refused(tmp_path: Path) -> None:
    point(tmp_path)
    with pytest.raises(NoGeneration, match="quebrada"):
        resolve_current(tmp_path)


def test_generation_without_json_is_not_usable(tmp_path: Path) -> None:
    (tmp_path / GID).mkdir()
    point(tmp_path)
    with pytest.raises(NoGeneration, match="geracao.json"):
        resolve_current(tmp_path)
    with pytest.raises(GenerationFileError):
        read_generation(tmp_path, GID)


def test_link_outside_the_base_or_with_bad_id_is_refused(tmp_path: Path) -> None:
    base = tmp_path / "geracoes"
    base.mkdir()
    elsewhere = make(tmp_path / "fora")
    os.symlink(elsewhere, base / "atual")
    with pytest.raises(NoGeneration):
        resolve_current(base)
    (base / "atual").unlink()
    (base / "qualquer").mkdir()
    (base / "qualquer" / "geracao.json").write_text("{}")
    os.symlink("qualquer", base / "atual")
    with pytest.raises(NoGeneration):
        resolve_current(base)


def test_plain_directory_named_atual_is_refused(tmp_path: Path) -> None:
    make(tmp_path)
    (tmp_path / "atual").mkdir()
    with pytest.raises(NoGeneration):
        resolve_current(tmp_path)


def test_read_generation_gives_capabilities(tmp_path: Path) -> None:
    make(tmp_path)
    info = read_generation(tmp_path, GID)
    assert info.id == GID
    assert info.python == "3.12.16"
    assert info.capabilities == Capabilities(
        check_out=True, sync_from_plan=True, sync_force=False, summary_json=True
    )


def test_read_current(tmp_path: Path) -> None:
    make(tmp_path)
    point(tmp_path)
    assert read_current(tmp_path).id == GID


def test_missing_capabilities_default_to_false(tmp_path: Path) -> None:
    folder = make(tmp_path)
    data = json.loads((folder / "geracao.json").read_text())
    del data["capacidades"]
    (folder / "geracao.json").write_text(json.dumps(data))
    assert read_generation(tmp_path, GID).capabilities == Capabilities()


@pytest.mark.parametrize(
    "over",
    [
        {"versao": 2},
        {"id": OTHER},
        {"python": "3.12"},
        {"python": 312},
        {"capacidades": []},
        {"capacidades": {"check_out": "sim"}},
    ],
)
def test_malformed_file_is_refused(tmp_path: Path, over: dict[str, object]) -> None:
    make(tmp_path, **over)
    with pytest.raises(GenerationFileError):
        read_generation(tmp_path, GID)


@pytest.mark.parametrize("text", ["", "{", "[]", "\xff"])
def test_unreadable_json_is_refused(tmp_path: Path, text: str) -> None:
    folder = make(tmp_path)
    (folder / "geracao.json").write_bytes(text.encode("latin-1"))
    with pytest.raises(GenerationFileError):
        read_generation(tmp_path, GID)


def test_bad_id_is_refused(tmp_path: Path) -> None:
    with pytest.raises(GenerationFileError):
        read_generation(tmp_path, "../x")


def test_python_patch_mismatch_refused(tmp_path: Path) -> None:
    make(tmp_path)
    info = read_generation(tmp_path, GID)
    check_python(info, (3, 12, 16))
    with pytest.raises(GenerationPythonMismatch) as caught:
        check_python(info, (3, 12, 17))
    message = str(caught.value)
    assert "3.12.16" in message and "3.12.17" in message
    assert f"geracoes/{GID}/venv/bin/quantilica" in message
    assert "update" in message
    assert caught.value.exit_code == 1


def test_check_python_refuses_other_minor_and_accepts_mapping() -> None:
    data = {"id": GID, "python": "3.12.16"}
    check_python(data, (3, 12, 16, "final", 0))
    with pytest.raises(GenerationPythonMismatch):
        check_python(data, (3, 13, 16))


def test_check_python_uses_the_running_interpreter_by_default() -> None:
    import sys

    here = ".".join(str(v) for v in sys.version_info[:3])
    check_python({"id": GID, "python": here})


def test_check_python_without_exact_version() -> None:
    with pytest.raises(GenerationFileError):
        check_python({"id": GID, "python": ">=3.12"}, (3, 12, 16))


def test_module_imports_only_the_standard_library() -> None:
    import ast

    tree = ast.parse(Path(current.__file__).read_text(encoding="utf-8"))
    import sys

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            names = [node.module or ""]
        else:
            continue
        for name in names:
            assert name.split(".")[0] in sys.stdlib_module_names | {"__future__"}
