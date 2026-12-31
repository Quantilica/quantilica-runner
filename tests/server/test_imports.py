"""Fronteira de importações do servidor, conferida por análise estática (AST).

Um teste de ``sys.modules`` não serve: importar qualquer submódulo de
``quantilica.core`` já traz o ``httpx2`` junto. A conferência lê o código.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

import quantilica.runner

PACKAGE_ROOT = Path(quantilica.runner.__file__).resolve().parent

ALWAYS_FORBIDDEN = {"sqlalchemy", "fastapi", "quantilica_portal", "workers"}
#: Único módulo que fala com ``httpx2``.
HTTPX_MODULES = {"ledger/transport.py", "ledgerapi.py"}
#: Único módulo que importa o analytics (só roda dentro da geração que converte).
ANALYTICS_MODULES = {"build_child.py"}
#: Módulos de linha de comando, os únicos que importam o ``typer``.
TYPER_MODULES = {"cli.py", "cli_update.py", "cli_setup.py"}
#: Terceiros permitidos só nos módulos de ``generations``: ``packaging`` para os
#: marcadores do lock (decisão de 31/12/2026, espelhada em ``test_boundaries.py``).
GENERATIONS_EXTERNAL = {"packaging"}
#: Só biblioteca padrão (mais os irmãos do próprio pacote).
STDLIB_ONLY = {
    "ledger/errors.py",
    "ledger/clock.py",
    "ledger/schema.py",
    "ledger/wsgi.py",
}
#: Dependência de ``quantilica`` permitida aos demais módulos.
CORE_ALLOWED = (
    "quantilica.core.ledger",
    "quantilica.core.ledger_contract",
    "quantilica.core.lake",
)


def _imports(tree: ast.AST) -> list[tuple[int, str, int]]:
    """Lista ``(linha, nome do módulo, nível relativo)`` de cada importação."""
    found: list[tuple[int, str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found += [(node.lineno, alias.name, 0) for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if module == "quantilica.core" and node.level == 0:
                # `from quantilica.core import ledger` importa o submódulo.
                found += [(node.lineno, f"{module}.{a.name}", 0) for a in node.names]
            else:
                found.append((node.lineno, module, node.level))
    return found


def _allowed(module: str, level: int, relative_path: str) -> str | None:
    """Devolve o motivo da recusa ou ``None`` se a importação é permitida."""
    if level > 0:
        return None  # irmão do próprio pacote
    top = module.split(".")[0]
    if top in ALWAYS_FORBIDDEN:
        return f"{top} é proibido no servidor"
    if top == "httpx2":
        if relative_path in HTTPX_MODULES:
            return None
        return "httpx2 só pode ser importado em ledger/transport.py"
    if top in sys.stdlib_module_names or top == "__future__":
        return None
    if top in GENERATIONS_EXTERNAL and relative_path.startswith("generations/"):
        return None  # exceção de 31/12/2026: marcadores do lock, só em generations
    if relative_path in STDLIB_ONLY:
        return f"{relative_path} só pode usar a biblioteca padrão"
    if top == "quantilica":
        if module == "quantilica.runner" or module.startswith("quantilica.runner."):
            return None
        if relative_path in ANALYTICS_MODULES and (
            module == "quantilica.analytics"
            or module.startswith("quantilica.analytics.")
        ):
            return None
        if any(module == ok or module.startswith(ok + ".") for ok in CORE_ALLOWED):
            return None
        return f"{module} fora da lista permitida"
    if top == "typer" and relative_path in TYPER_MODULES:
        return None
    return f"{top} não está na lista permitida"


def find_violations(root: Path) -> list[str]:
    """Percorre ``root`` e devolve ``caminho:linha: motivo`` de cada violação."""
    violations: list[str] = []
    for path in sorted(root.rglob("*.py")):
        relative = path.relative_to(root).as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for line, module, level in _imports(tree):
            reason = _allowed(module, level, relative)
            if reason:
                violations.append(f"{relative}:{line}: {reason}")
    return violations


def test_package_respects_the_import_boundary() -> None:
    assert find_violations(PACKAGE_ROOT) == []


def test_checker_scans_the_ledger_modules() -> None:
    names = {p.name for p in (PACKAGE_ROOT / "ledger").glob("*.py")}
    assert {"errors.py", "clock.py", "db.py", "schema.py"} <= names


@pytest.mark.parametrize(
    ("relative", "source", "expected"),
    [
        ("ledger/db.py", "import sqlalchemy\n", "sqlalchemy"),
        ("ledger/db.py", "from fastapi import FastAPI\n", "fastapi"),
        ("ledger/db.py", "import quantilica_portal.core\n", "quantilica_portal"),
        ("ledger/db.py", "import workers.ingest\n", "workers"),
        ("ledger/db.py", "import httpx2\n", "httpx2 só"),
        ("ledger/runs.py", "from httpx2 import Client\n", "httpx2 só"),
        ("ledger/clock.py", "import pydantic\n", "biblioteca padrão"),
        ("ledger/errors.py", "from quantilica.core import ledger\n", "biblioteca"),
        ("ledger/runs.py", "from quantilica.core import http\n", "fora da lista"),
        ("ledger/runs.py", "import requests\n", "não está na lista"),
        ("ledger/runs.py", "from quantilica.core.http import x\n", "fora da lista"),
    ],
)
def test_checker_rejects_violations(
    tmp_path: Path, relative: str, source: str, expected: str
) -> None:
    target = tmp_path / relative
    target.parent.mkdir(parents=True)
    target.write_text("import os\n" + source, encoding="utf-8")
    violations = find_violations(tmp_path)
    assert len(violations) == 1
    assert violations[0].startswith(f"{relative}:2:")
    assert expected in violations[0]


@pytest.mark.parametrize(
    ("relative", "source"),
    [
        ("ledger/transport.py", "import httpx2\n"),
        ("ledger/runs.py", "from quantilica.core.ledger import LedgerClient\n"),
        ("ledger/runs.py", "from quantilica.core import ledger_contract\n"),
        ("ledger/runs.py", "from quantilica.core.ledger_contract import limits\n"),
        ("ledger/runs.py", "from . import db\nfrom .errors import LedgerProblem\n"),
        ("ledger/wsgi.py", "from wsgiref.simple_server import make_server\n"),
        ("ledger/clock.py", "from .errors import LedgerProblem\n"),
    ],
)
def test_checker_accepts_allowed_imports(
    tmp_path: Path, relative: str, source: str
) -> None:
    target = tmp_path / relative
    target.parent.mkdir(parents=True)
    target.write_text(source, encoding="utf-8")
    assert find_violations(tmp_path) == []
