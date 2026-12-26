"""Tabela de custo por fonte: quanto custa reconstruir o lake de uma fonte.

Os dados ficam em ``data/costs.toml``. Cada campo sem medição vale ``"nao_medido"``;
nada é estimado. Um número só aparece em registro de origem ``medido``, acompanhado
dos parâmetros em que foi medido.
"""

from __future__ import annotations

import math
import tomllib
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from functools import cache
from importlib import resources
from typing import Any

from .config import ConfigError
from .durations import parse_duration
from .sources import known_sources, resolve_source

NOT_MEASURED = "nao_medido"
_FIELDS = ("bruto_gb", "lake_gb", "tempo_reconstrucao", "memoria_pico_gb")
_ORIGINS = ("medido", NOT_MEASURED)


@dataclass(frozen=True)
class Cost:
    """Custo de uma fonte; ``None`` em um campo significa não medido."""

    source: str
    bruto_gb: float | None
    lake_gb: float | None
    tempo_reconstrucao: float | None  # segundos
    memoria_pico_gb: float | None
    origem: str
    parametros: str

    @property
    def measured(self) -> bool:
        return self.origem == "medido"


def _fail(where: str, message: str) -> ConfigError:
    return ConfigError(f"tabela de custo: {where}: {message}")


def _number(sid: str, key: str, value: object) -> float | None:
    where = f"[fontes.{sid}].{key}"
    if value == NOT_MEASURED:
        return None
    if key == "tempo_reconstrucao":
        if not isinstance(value, str):
            raise _fail(where, f"deve ser uma duração em texto ou {NOT_MEASURED!r}")
        try:
            seconds = parse_duration(value)
        except ValueError as error:
            raise _fail(where, str(error)) from None
        if seconds is None:
            raise _fail(where, "duração zero não é uma medida")
        return seconds
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _fail(where, f"deve ser número ou {NOT_MEASURED!r}, veio {value!r}")
    if not math.isfinite(value) or value <= 0:
        raise _fail(where, f"deve ser positivo, veio {value!r}")
    return float(value)


def _cost(sid: str, raw: object) -> Cost:
    where = f"[fontes.{sid}]"
    if not isinstance(raw, dict):
        raise _fail(where, "deve ser uma tabela")
    allowed = {*_FIELDS, "origem", "parametros"}
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise _fail(where, f"campo desconhecido: {', '.join(unknown)}")
    missing = [key for key in (*_FIELDS, "origem", "parametros") if key not in raw]
    if missing:
        raise _fail(where, f"campo ausente: {', '.join(missing)}")
    origin = raw["origem"]
    if origin not in _ORIGINS:
        raise _fail(
            f"{where}.origem", f"deve ser 'medido' ou 'nao_medido', veio {origin!r}"
        )
    params = raw["parametros"]
    if not isinstance(params, str):
        raise _fail(f"{where}.parametros", "deve ser texto")
    values = {key: _number(sid, key, raw[key]) for key in _FIELDS}
    has_number = any(v is not None for v in values.values())
    if origin == NOT_MEASURED and has_number:
        raise _fail(where, "número sem origem 'medido'")
    if origin == "medido" and not has_number:
        raise _fail(where, "origem 'medido' sem nenhum valor medido")
    if origin == "medido" and not params.strip():
        raise _fail(f"{where}.parametros", "uma medição exige seus parâmetros")
    return Cost(
        source=sid,
        origem=origin,
        parametros=params.strip(),
        **values,
    )


def parse_costs(
    data: Mapping[str, Any], known: Collection[str] | None = None
) -> dict[str, Cost]:
    """Valida o conteúdo do TOML e devolve o custo por id de fonte.

    ``known`` são os ids aceitos (padrão: a tabela de fontes do pacote).
    """
    ids = known_sources() if known is None else known
    unknown = sorted(set(data) - {"fontes"})
    if unknown:
        raise _fail("raiz", f"chave desconhecida: {', '.join(unknown)}")
    raw = data.get("fontes", {})
    if not isinstance(raw, dict):
        raise _fail("[fontes]", "deve ser uma tabela")
    table: dict[str, Cost] = {}
    for sid, body in raw.items():
        if sid not in ids:
            raise _fail(f"[fontes.{sid}]", "fonte fora da tabela de fontes")
        table[sid] = _cost(sid, body)
    return table


@cache
def load_costs() -> Mapping[str, Cost]:
    """Tabela de custo que acompanha o pacote (só as fontes com registro)."""
    text = resources.files("quantilica.runner").joinpath("data/costs.toml")
    try:
        data = tomllib.loads(text.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as error:
        raise ConfigError(f"tabela de custo: TOML inválido: {error}") from None
    return parse_costs(data)


def cost_of(source: str, table: Mapping[str, Cost] | None = None) -> Cost:
    """Custo da fonte (id ou apelido); sem registro, tudo vale não medido."""
    sid = resolve_source(source).id
    costs = load_costs() if table is None else table
    found = costs.get(sid)
    if found is not None:
        return found
    return Cost(
        source=sid,
        bruto_gb=None,
        lake_gb=None,
        tempo_reconstrucao=None,
        memoria_pico_gb=None,
        origem=NOT_MEASURED,
        parametros="",
    )
