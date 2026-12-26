"""A suíte de contrato só fala HTTP: não importa o pacote de coleta nem SQLAlchemy."""

from __future__ import annotations

import ast
from pathlib import Path

#: Montados por partes para que este arquivo não contenha os nomes que procura.
FORBIDDEN = {"work" + "ers", "sql" + "alchemy"}
HERE = Path(__file__).parent


def test_the_suite_only_speaks_http() -> None:
    found: list[str] = []
    for path in sorted(HERE.glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                names = [node.module or ""]
            found += [
                f"{path.name}:{node.lineno}: {name}"
                for name in names
                if name.split(".")[0] in FORBIDDEN
            ]
    assert found == []
