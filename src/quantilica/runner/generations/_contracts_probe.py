"""Sonda executada pelo Python da geração, com ``-I``, num arquivo copiado.

Só usa a biblioteca padrão e nunca importa o runner nem o core: a geração que se
inspeciona pode ser mais velha ou mais nova que quem pergunta. Escreve um objeto JSON
na saída padrão.

* sem argumento: para cada entry point do grupo ``quantilica.lake`` devolve
  ``{fonte: {"conversor", "datasets", "pacote", "versao", "erro"}}``;
* ``layout``: devolve ``{"lake_layout": n ou null}`` do core da geração;
* ``ledger``: devolve ``{"ledger_schema": n ou null}`` do runner da geração.
"""

from __future__ import annotations

import importlib
import importlib.util
import json
import sys
import tomllib
from importlib import metadata
from pathlib import Path
from typing import Any

GROUP = "quantilica.lake"
LEDGER_SCHEMA_MODULE = "quantilica.runner.ledger.schema"
CONTRACT_DIR = "contratos"
SUFFIX = ".columns.toml"


def _version(value: Any) -> int | None:
    if type(value) is int and value >= 1:
        return value
    return None


def _datasets(top_level: str) -> dict[str, int]:
    """Versões por dataset, lidas sem executar o pacote (``find_spec`` só localiza)."""
    try:
        spec = importlib.util.find_spec(top_level)
    except (ImportError, ValueError):
        return {}
    if spec is None or not spec.submodule_search_locations:
        return {}
    found: dict[str, int] = {}
    for location in spec.submodule_search_locations:
        folder = Path(location) / CONTRACT_DIR
        try:
            files = sorted(folder.glob(f"*{SUFFIX}"))
        except OSError:
            continue
        for file in files:
            try:
                data = tomllib.loads(file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            section = data.get("dataset")
            if not isinstance(section, dict):
                continue
            version = _version(section.get("contract_version"))
            if version is not None:
                found[file.name.removesuffix(SUFFIX)] = version
    return dict(sorted(found.items()))


def _entry(ep: metadata.EntryPoint) -> dict[str, Any]:
    dist = ep.dist
    entry: dict[str, Any] = {
        "conversor": None,
        "datasets": _datasets(ep.value.split(":")[0].split(".")[0].strip()),
        "pacote": dist.metadata["Name"] if dist is not None else None,
        "versao": dist.version if dist is not None else None,
        "erro": None,
    }
    try:
        converter = ep.load()
    except BaseException as exc:  # noqa: BLE001 - qualquer falha de carga é registrada
        entry["erro"] = f"{type(exc).__name__}: {exc}"
        return entry
    entry["conversor"] = _version(getattr(converter, "contract_version", None))
    return entry


def probe() -> dict[str, Any]:
    result: dict[str, Any] = {}
    for ep in metadata.entry_points(group=GROUP):
        result[ep.name] = _entry(ep)
    return result


def ledger() -> dict[str, Any]:
    # Importação por nome: a sonda não faz parte do runner que ela mede.
    try:
        schema = importlib.import_module(LEDGER_SCHEMA_MODULE)
        version = getattr(schema, "SCHEMA_VERSION", None)
    except Exception:  # noqa: BLE001 - runner sem o módulo: o esquema é desconhecido
        return {"ledger_schema": None}
    return {"ledger_schema": _version(version)}


def layout() -> dict[str, Any]:
    try:
        lake = importlib.import_module("quantilica.core.lake")
        version = getattr(lake, "LAYOUT_VERSION", None)
    except Exception:  # noqa: BLE001 - core sem o módulo: o layout é desconhecido
        return {"lake_layout": None}
    return {"lake_layout": _version(version)}


def main(argv: list[str]) -> int:
    if argv[:1] == ["ledger"]:
        result = ledger()
    elif argv[:1] == ["layout"]:
        result = layout()
    else:
        result = probe()
    sys.stdout.write(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
