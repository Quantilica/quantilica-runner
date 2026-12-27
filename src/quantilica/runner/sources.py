"""Tabela de fontes: os fatos públicos de cada fonte que o runner conhece.

Os dados ficam em ``data/sources.toml``. Aqui só há leitura, validação e a resolução
de um nome (id ou apelido) para a fonte. Nada da tabela diz onde ou quando a fonte
roda: isso é da configuração de cada instalação.
"""

from __future__ import annotations

import tomllib
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from functools import cache
from importlib import resources
from typing import Any

from .config import POOLS, ConfigError

_KEYS = (
    "distribuicao",
    "aliases",
    "pool",
    "subpasta_bruto",
    "plano_excluido",
    "restricao",
    "dados_pessoais",
    "cadencia",
    "tls_legado",
)
_REQUIRED = tuple(key for key in _KEYS if key != "cadencia")
_BOOLS = ("plano_excluido", "restricao", "dados_pessoais", "tls_legado")


@dataclass(frozen=True)
class Source:
    """Fatos públicos de uma fonte."""

    id: str
    distribuicao: str
    aliases: tuple[str, ...]
    pool: str
    subpasta_bruto: str
    plano_excluido: bool
    restricao: bool
    dados_pessoais: bool
    cadencia: str | None
    tls_legado: bool


def _fail(where: str, message: str) -> ConfigError:
    return ConfigError(f"tabela de fontes: {where}: {message}")


def _text(raw: Mapping[str, Any], key: str, where: str) -> str:
    value = raw[key]
    if not isinstance(value, str) or not value.strip():
        raise _fail(f"{where}.{key}", f"deve ser texto não vazio, veio {value!r}")
    return value


def _source(sid: str, raw: object) -> Source:
    where = f"[fontes.{sid}]"
    if not isinstance(raw, dict):
        raise _fail(where, "deve ser uma tabela")
    unknown = sorted(set(raw) - set(_KEYS))
    if unknown:
        raise _fail(where, f"campo desconhecido: {', '.join(unknown)}")
    missing = [key for key in _REQUIRED if key not in raw]
    if missing:
        raise _fail(where, f"campo ausente: {', '.join(missing)}")
    for key in _BOOLS:
        if not isinstance(raw[key], bool):
            raise _fail(f"{where}.{key}", f"deve ser true ou false, veio {raw[key]!r}")
    aliases = raw["aliases"]
    if not isinstance(aliases, list) or not all(
        isinstance(a, str) and a.strip() for a in aliases
    ):
        raise _fail(f"{where}.aliases", "deve ser uma lista de textos não vazios")
    pool = _text(raw, "pool", where)
    if pool not in POOLS:
        raise _fail(
            f"{where}.pool", f"deve ser um de {', '.join(POOLS)}, veio {pool!r}"
        )
    cadencia = _text(raw, "cadencia", where) if "cadencia" in raw else None
    source = Source(
        id=sid,
        distribuicao=_text(raw, "distribuicao", where),
        aliases=tuple(aliases),
        pool=pool,
        subpasta_bruto=_text(raw, "subpasta_bruto", where),
        plano_excluido=raw["plano_excluido"],
        restricao=raw["restricao"],
        dados_pessoais=raw["dados_pessoais"],
        cadencia=cadencia,
        tls_legado=raw["tls_legado"],
    )
    _check_subdir(source)
    return source


def _check_subdir(source: Source) -> None:
    if source.subpasta_bruto != source.id:
        raise ConfigError(
            f"fonte {source.id!r}: a subpasta do bruto ({source.subpasta_bruto!r}) "
            "deve ser igual ao id da fonte; depósito, visão e ledger usam o mesmo nome"
        )


def parse_sources(data: Mapping[str, Any]) -> dict[str, Source]:
    """Valida o conteúdo do TOML e devolve as fontes por id.

    Recusa campo desconhecido, pool fora dos conhecidos, subpasta do bruto diferente
    do id e apelido repetido ou igual ao id de outra fonte.
    """
    unknown = sorted(set(data) - {"fontes"})
    if unknown:
        raise _fail("raiz", f"chave desconhecida: {', '.join(unknown)}")
    raw = data.get("fontes", {})
    if not isinstance(raw, dict):
        raise _fail("[fontes]", "deve ser uma tabela")
    table = {sid: _source(sid, body) for sid, body in raw.items()}
    owner: dict[str, str] = {sid: sid for sid in table}
    for source in table.values():
        for alias in source.aliases:
            if alias in owner:
                raise _fail(
                    f"[fontes.{source.id}].aliases",
                    f"{alias!r} já nomeia a fonte {owner[alias]!r}",
                )
            owner[alias] = source.id
    return table


@cache
def load_sources() -> Mapping[str, Source]:
    """Tabela de fontes que acompanha o pacote."""
    text = resources.files("quantilica.runner").joinpath("data/sources.toml")
    try:
        data = tomllib.loads(text.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as error:
        raise ConfigError(f"tabela de fontes: TOML inválido: {error}") from None
    return parse_sources(data)


def resolve_source(name: str, table: Mapping[str, Source] | None = None) -> Source:
    """Devolve a fonte de um id ou apelido.

    Levanta :class:`~quantilica.runner.config.ConfigError` (saída 78) para nome
    desconhecido e para fonte cuja subpasta do bruto difere do id.
    """
    sources = load_sources() if table is None else table
    source = sources.get(name)
    if source is None:
        for candidate in sources.values():
            if name in candidate.aliases:
                source = candidate
                break
    if source is None:
        known = ", ".join(sorted(sources))
        raise ConfigError(f"fonte desconhecida: {name!r} (conhecidas: {known})")
    _check_subdir(source)
    return source


def known_sources() -> frozenset[str]:
    """Ids da tabela, no formato que ``parse_config`` espera em ``known_sources``."""
    return frozenset(load_sources())


def restricted_sources() -> frozenset[str]:
    """Ids das fontes de redistribuição restrita, que exigem aceite explícito."""
    return frozenset(sid for sid, s in load_sources().items() if s.restricao)


def personal_data_sources() -> frozenset[str]:
    """Ids das fontes com dados que identificam pessoas naturais (só aviso)."""
    return frozenset(sid for sid, s in load_sources().items() if s.dados_pessoais)


def sources_by_pool(pool: str, among: Collection[str] | None = None) -> list[Source]:
    """Fontes de um pool, em ordem de id; ``among`` restringe aos ids dados."""
    return [
        s
        for sid, s in sorted(load_sources().items())
        if s.pool == pool and (among is None or sid in among)
    ]
