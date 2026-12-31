"""Fronteiras de importação do pacote, conferidas por análise estática (AST).

Complementa ``tests/server/test_imports.py``, que cuida do servidor embutido. Aqui
valem as regras dos módulos de execução, e a conferência olha o código, não o
``sys.modules``: importar um submódulo do core já traz dependências junto.
"""

from __future__ import annotations

import ast
import sys
from collections import deque
from pathlib import Path

import pytest

import quantilica.runner

PACKAGE_ROOT = Path(quantilica.runner.__file__).resolve().parent
PREFIX = "quantilica.runner"

#: Só biblioteca padrão, ``quantilica.core`` e os irmãos; nunca o servidor embutido.
PURE = {
    "deposit", "view", "build", "contract_diff", "locks", "pools", "disk", "proc",
    "failure", "durations", "paths", "config", "units",
}  # fmt: skip
PURE_PACKAGES = ("generations",)
#: Única dependência de terceiros permitida em ``generations``: os marcadores do lock
#: (``packaging.markers``). Exceção decidida em 31/12/2026; ver ``test_imports.py``.
PURE_PACKAGES_EXTERNAL = ("packaging",)
#: Só ``typer`` e a biblioteca padrão no topo; o ledger não aparece nem por tabela.
LIGHT = {"cli", "cli_update", "cli_setup", "status", "setup"}
#: Único módulo que fala HTTP com o transporte do servidor embutido.
LEDGER_CLIENT = "ledgerapi"
#: Único módulo que importa o analytics, no topo, porque só roda dentro da geração.
ANALYTICS_MODULE = "build_child"

FORBIDDEN_ROOTS = {
    "workers",
    "quantilica_workers",
    "quantilica_portal",
    "quantilica_cli",
}
FORBIDDEN_DOTTED = ("quantilica.workers", "quantilica.portal", "quantilica.cli")
LEDGER = f"{PREFIX}.ledger"
LEDGER_API = f"{PREFIX}.{LEDGER_CLIENT}"


def _module_name(relative: str) -> str:
    parts = relative.removesuffix(".py").split("/")
    if parts[-1] == "__init__":
        parts.pop()
    return ".".join([PREFIX, *parts])


def _absolute(node: ast.ImportFrom, module: str, is_package: bool) -> str:
    if node.level == 0:
        return node.module or ""
    base = module.split(".")
    if not is_package:
        base = base[:-1]
    base = base[: len(base) - (node.level - 1)]
    return ".".join([*base, *([node.module] if node.module else [])])


def imports_of(
    tree: ast.AST, module: str, is_package: bool, *, top_level_only: bool = False
) -> list[tuple[int, str]]:
    """``(linha, módulo absoluto)`` de cada importação; ``from x import y`` traz ``x.y``."""
    found: list[tuple[int, str]] = []

    def visit(nodes: list[ast.stmt]) -> None:
        for node in nodes:
            if isinstance(node, ast.Import):
                found.extend((node.lineno, alias.name) for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                base = _absolute(node, module, is_package)
                found.append((node.lineno, base))
                found.extend(
                    (node.lineno, f"{base}.{a.name}")
                    for a in node.names
                    if a.name != "*"
                )
            elif top_level_only and isinstance(
                node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
            ):
                continue
            else:
                for child in ast.iter_child_nodes(node):
                    if isinstance(child, ast.stmt):
                        visit([child])

    if top_level_only:
        assert isinstance(tree, ast.Module)
        visit(tree.body)
    else:
        for node in ast.walk(tree):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                visit([node])
    return found


def _top(name: str) -> str:
    return name.split(".")[0]


def _is_stdlib(name: str) -> bool:
    return _top(name) in sys.stdlib_module_names or name == "__future__"


def _under(name: str, root: str) -> bool:
    return name == root or name.startswith(root + ".")


def _forbidden_everywhere(name: str) -> str | None:
    if _top(name) in FORBIDDEN_ROOTS or any(_under(name, d) for d in FORBIDDEN_DOTTED):
        return f"{name} é proibido no pacote público"
    return None


def _kind(relative: str) -> str:
    stem = relative.removesuffix(".py")
    if stem in PURE or stem.split("/")[0] in PURE_PACKAGES:
        return "pure"
    if stem in LIGHT:
        return "light"
    if stem == LEDGER_CLIENT:
        return "ledgerapi"
    if stem == ANALYTICS_MODULE:
        return "analytics"
    return "other"


def _module_file(root: Path, name: str) -> Path | None:
    if not _under(name, PREFIX):
        return None
    parts = name.split(".")[2:]
    base = root.joinpath(*parts)
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if candidate.is_file():
            return candidate
    return None


def _closure_reaches_ledger(root: Path, start: str) -> str | None:
    """Percorre os imports (inclusive dentro de funções) e devolve a cadeia até o ledger."""
    queue = deque([(start, [start])])
    seen = {start}
    while queue:
        name, chain = queue.popleft()
        file = _module_file(root, name)
        if file is None:
            continue
        relative = file.relative_to(root).as_posix()
        tree = ast.parse(file.read_text(encoding="utf-8"))
        for _, imported in imports_of(
            tree, _module_name(relative), file.name == "__init__.py"
        ):
            if _under(imported, LEDGER) or _under(imported, LEDGER_API):
                return " -> ".join([*chain, imported])
            parents = [
                ".".join(imported.split(".")[:i])
                for i in range(3, len(imported.split(".")) + 1)
            ]
            for candidate in parents:
                if _under(candidate, PREFIX) and candidate not in seen:
                    seen.add(candidate)
                    queue.append((candidate, [*chain, candidate]))
    return None


def find_violations(root: Path) -> list[str]:
    """Percorre ``root`` e devolve ``caminho:linha: motivo`` de cada violação."""
    violations: list[str] = []
    for path in sorted(root.rglob("*.py")):
        relative = path.relative_to(root).as_posix()
        kind = _kind(relative)
        module = _module_name(relative)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        is_package = path.name == "__init__.py"
        for line, name in imports_of(tree, module, is_package):
            reason = _forbidden_everywhere(name)
            if (
                reason is None
                and _under(name, "quantilica.analytics")
                and kind != "analytics"
            ):
                reason = f"quantilica.analytics só pode ser importado em {ANALYTICS_MODULE}.py"
            if reason is None and kind == "pure":
                if _under(name, LEDGER):
                    reason = "módulo de execução não importa quantilica.runner.ledger"
                elif not (
                    _is_stdlib(name)
                    or _under(name, PREFIX)
                    or _under(name, "quantilica.core")
                    or name == "quantilica"
                    or (
                        relative.split("/")[0] in PURE_PACKAGES
                        and _top(name) in PURE_PACKAGES_EXTERNAL
                    )
                ):
                    reason = f"{name} fora de biblioteca padrão e quantilica.core"
            if reason is None and kind == "ledgerapi":
                allowed = (
                    _is_stdlib(name)
                    or _top(name) == "httpx2"
                    or _under(name, PREFIX)
                    or name == "quantilica"
                    or _under(name, "quantilica.core")
                )
                if not allowed:
                    reason = f"{name} fora de httpx2, quantilica.runner.ledger e o core"
            if reason:
                violations.append(f"{relative}:{line}: {reason}")
        if kind == "analytics":
            top_names = {
                n for _, n in imports_of(tree, module, is_package, top_level_only=True)
            }
            if not any(_under(n, "quantilica.analytics") for n in top_names):
                violations.append(
                    f"{relative}:1: o analytics deve ser importado no topo do módulo"
                )
        if kind == "light":
            for line, name in imports_of(tree, module, is_package, top_level_only=True):
                if not (
                    _is_stdlib(name)
                    or _top(name) == "typer"
                    or _under(name, PREFIX)
                    or name == "quantilica"
                ):
                    violations.append(
                        f"{relative}:{line}: {name} no topo; só typer e biblioteca padrão"
                    )
            chain = _closure_reaches_ledger(root, module)
            if chain:
                violations.append(f"{relative}:1: alcança o ledger: {chain}")
    return violations


def test_package_respects_the_execution_boundaries() -> None:
    assert find_violations(PACKAGE_ROOT) == []


def test_checker_sees_the_modules_of_this_package() -> None:
    seen = {p.relative_to(PACKAGE_ROOT).as_posix() for p in PACKAGE_ROOT.rglob("*.py")}
    assert {"config.py", "durations.py", "paths.py"} <= seen
    assert all(
        _kind(name) == "pure" for name in ("config.py", "durations.py", "paths.py")
    )


def write(root: Path, files: dict[str, str]) -> None:
    for relative, source in files.items():
        target = root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")


@pytest.mark.parametrize(
    ("files", "expected"),
    [
        (
            {"deposit.py": "from quantilica.runner.ledger import db\n"},
            "não importa quantilica.runner.ledger",
        ),
        (
            {"locks.py": "import quantilica.runner.ledger.keys\n"},
            "não importa quantilica.runner.ledger",
        ),
        (
            {"view.py": "from quantilica.runner import ledger\n"},
            "não importa quantilica.runner.ledger",
        ),
        (
            {"generations/lockfile.py": "from ..ledger import db\n"},
            "não importa quantilica.runner.ledger",
        ),
        ({"proc.py": "import httpx2\n"}, "fora de biblioteca padrão"),
        ({"units.py": "import typer\n"}, "fora de biblioteca padrão"),
        (
            {"config.py": "from quantilica.analytics import lake\n"},
            "só pode ser importado em build_child",
        ),
        (
            {"run/stages.py": "import quantilica.analytics\n"},
            "só pode ser importado em build_child",
        ),
        ({"build.py": "import quantilica_workers\n"}, "proibido no pacote público"),
        (
            {"other.py": "from quantilica.portal import x\n"},
            "proibido no pacote público",
        ),
        ({"ledgerapi.py": "import requests\n"}, "fora de httpx2"),
        (
            {"build_child.py": "def f():\n    import quantilica.analytics\n"},
            "importado no topo",
        ),
        ({"cli.py": "import requests\n"}, "no topo"),
        ({"status.py": "from quantilica.core import http\n"}, "no topo"),
        ({"setup.py": "from quantilica.runner import ledgerapi\n"}, "alcança o ledger"),
        # A exceção de packaging vale só em generations (decisão de 31/12/2026).
        ({"deposit.py": "import packaging\n"}, "fora de biblioteca padrão"),
        (
            {"generations/lockfile.py": "import requests\n"},
            "fora de biblioteca padrão",
        ),
        (
            {"cli.py": "def run():\n    from quantilica.runner import ledger\n"},
            "alcança o ledger",
        ),
        (
            {
                "cli.py": "from quantilica.runner import config\n",
                "config.py": "def f():\n    from quantilica.runner.ledgerapi import X\n",
                "ledgerapi.py": "import httpx2\n",
            },
            "cli -> quantilica.runner.config -> quantilica.runner.ledgerapi",
        ),
        (
            {
                "status.py": "from . import helpers\n",
                "helpers.py": "from .ledger import db\n",
                "ledger/__init__.py": "",
                "ledger/db.py": "",
            },
            "alcança o ledger",
        ),
    ],
)
def test_checker_rejects_violations(
    tmp_path: Path, files: dict[str, str], expected: str
) -> None:
    write(tmp_path, files)
    violations = find_violations(tmp_path)
    assert violations, "nenhuma violação encontrada"
    assert any(expected in v for v in violations), violations


@pytest.mark.parametrize(
    "files",
    [
        {
            "deposit.py": "import os\nfrom quantilica.core import ledger_contract\nfrom quantilica.runner import paths\n"
        },
        {"build.py": "import json\nfrom quantilica.runner.contract_diff import X\n"},
        {"generations/layout.py": "from ..paths import Folders\nimport pathlib\n"},
        {
            "ledgerapi.py": "import httpx2\nfrom quantilica.runner.ledger.transport import open_embedded_client\n"
        },
        {
            "build_child.py": "import json\nfrom quantilica.analytics import lake_build\n"
        },
        {
            "cli.py": "import typer\nfrom quantilica.runner import config\n\ndef run():\n    import subprocess\n",
            "config.py": "import os\n",
        },
        {
            "run/stages.py": "import json\nfrom quantilica.runner.ledgerapi import LedgerAccess\n"
        },
    ],
)
def test_checker_accepts_what_the_rules_allow(
    tmp_path: Path, files: dict[str, str]
) -> None:
    write(tmp_path, files)
    assert find_violations(tmp_path) == []
