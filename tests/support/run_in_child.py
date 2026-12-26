"""Roda um alvo com uma ``FakeCollection`` num subprocesso.

Uso: ``python run_in_child.py SPEC.json``. O arquivo traz ``target``
(``modulo:funcao``), ``collection`` (argumentos de ``FakeCollection``; ``journal`` e
``script`` de exemplo ficam como dados) e ``args`` (nomeados, passados ao alvo). O
alvo é chamado como ``target(collection, **args)``. Serve às quedas: o teste inicia o
processo, espera a morte por ``SIGKILL`` (que a própria ``FakeCollection`` provoca no
ponto pedido) e retoma no processo do teste.
"""

from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent.parent


def _resolve(target: str):
    module, _, attr = target.partition(":")
    return getattr(importlib.import_module(module), attr)


def main(argv: list[str]) -> int:
    if str(TESTS_DIR) not in sys.path:
        sys.path.insert(0, str(TESTS_DIR))
    spec = json.loads(Path(argv[1]).read_text(encoding="utf-8"))
    from support.fake_collection import FakeCollection

    options = dict(spec.get("collection", {}))
    if options.get("journal") is not None:
        options["journal"] = Path(options["journal"])
    collection = FakeCollection(**options)
    target = _resolve(spec["target"])
    target(collection, **spec.get("args", {}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
