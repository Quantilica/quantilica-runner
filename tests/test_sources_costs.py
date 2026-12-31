"""Tabelas de fontes e de custo: conteúdo publicado e validação."""

from __future__ import annotations

import re
import tomllib
from dataclasses import replace
from importlib import resources
from typing import Any

import pytest

from quantilica.runner.config import POOLS, ConfigError, parse_config
from quantilica.runner.costs import NOT_MEASURED, cost_of, load_costs, parse_costs
from quantilica.runner.sources import (
    Source,
    known_sources,
    load_sources,
    parse_sources,
    personal_data_sources,
    resolve_source,
    restricted_sources,
    sources_by_pool,
)

DATA = ("sources.toml", "costs.toml")
FORBIDDEN_KEYS = {
    "host", "pull_bruto", "heavy_legacy", "cron_names", "jobs", "env", "nota",
    "horario", "schedule", "timeout", "command", "caminho", "path",
}  # fmt: skip


def _raw(name: str) -> dict[str, Any]:
    text = resources.files("quantilica.runner").joinpath(f"data/{name}")
    return tomllib.loads(text.read_text(encoding="utf-8"))


def _source_body(**over: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "distribuicao": "x-fetcher",
        "aliases": [],
        "pool": "heavy-io",
        "subpasta_bruto": "x",
        "plano_excluido": False,
        "restricao": False,
        "dados_pessoais": False,
        "tls_legado": False,
    }
    body.update(over)
    return body


def _cost_body(**over: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "bruto_gb": NOT_MEASURED,
        "lake_gb": NOT_MEASURED,
        "tempo_reconstrucao": NOT_MEASURED,
        "memoria_pico_gb": NOT_MEASURED,
        "origem": NOT_MEASURED,
        "parametros": "",
    }
    body.update(over)
    return body


# --- Fontes ---------------------------------------------------------------------


def test_table_has_every_source() -> None:
    sources = load_sources()
    assert len(sources) == 30
    assert {"pdet", "rfb-cnpj", "datasus", "b3", "bcb-sgs"} <= set(sources)
    assert known_sources() == frozenset(sources)


def test_table_subdir_equals_id() -> None:
    for sid, source in load_sources().items():
        assert source.subpasta_bruto == sid


def test_table_pools_are_known() -> None:
    assert {s.pool for s in load_sources().values()} <= set(POOLS)


def test_table_copies_only_the_listed_fields() -> None:
    allowed = {
        "distribuicao", "aliases", "pool", "subpasta_bruto", "plano_excluido",
        "restricao", "dados_pessoais", "cadencia", "tls_legado",
    }  # fmt: skip
    for sid, body in _raw("sources.toml")["fontes"].items():
        assert set(body) <= allowed, sid
        assert not set(body) & FORBIDDEN_KEYS


def test_restricted_sources() -> None:
    assert restricted_sources() == frozenset({"b3"})


def test_every_source_declares_personal_data() -> None:
    for sid, body in _raw("sources.toml")["fontes"].items():
        assert isinstance(body["dados_pessoais"], bool), sid


def test_personal_data_sources() -> None:
    assert personal_data_sources() == frozenset(
        {
            "anac", "aneel", "anp", "antt", "camara", "capes", "cvm", "datasus",
            "pgfn", "rfb-cnpj", "transparencia-sp", "tse",
        }
    )  # fmt: skip
    assert not personal_data_sources() & restricted_sources()


def test_known_facts_survive() -> None:
    sources = load_sources()
    assert sources["comex"].tls_legado and sources["inep"].tls_legado
    assert sources["ibge-sidra"].plano_excluido
    assert sources["bcb-sgs"].plano_excluido
    assert sources["rfb-cnpj"].aliases == ("rfb",)
    assert sources["rfb-cnpj"].distribuicao == "rfb-cnpj-fetcher"
    assert sources["infosiga"].cadencia is None
    assert sources["pdet"].cadencia == "monthly"


def test_sources_by_pool() -> None:
    heavy = {s.id for s in sources_by_pool("heavy-io")}
    assert "pdet" in heavy and "bcb-sgs" not in heavy
    assert [s.id for s in sources_by_pool("heavy-io", {"pdet", "anac"})] == [
        "anac",
        "pdet",
    ]


def test_resolve_by_id_and_alias() -> None:
    assert resolve_source("rfb-cnpj").id == "rfb-cnpj"
    assert resolve_source("rfb").id == "rfb-cnpj"
    assert resolve_source("secex-comex").id == "comex"


def test_resolve_unknown_is_config_error() -> None:
    with pytest.raises(ConfigError, match="desconhecida"):
        resolve_source("nao-existe")
    assert ConfigError.exit_code == 78


def test_resolve_refuses_other_subdir() -> None:
    odd = replace(load_sources()["pdet"], subpasta_bruto="outra")
    with pytest.raises(ConfigError, match="subpasta"):
        resolve_source("pdet", {"pdet": odd})


def test_parse_refuses_other_subdir() -> None:
    with pytest.raises(ConfigError, match="subpasta"):
        parse_sources({"fontes": {"x": _source_body(subpasta_bruto="y")}})


@pytest.mark.parametrize(
    "over",
    [
        {"pool": "outro"},
        {"restricao": "sim"},
        {"dados_pessoais": "sim"},
        {"dados_pessoais": 1},
        {"aliases": "a"},
        {"extra": 1},
        {"distribuicao": ""},
    ],
)
def test_parse_refuses_bad_fields(over: dict[str, Any]) -> None:
    with pytest.raises(ConfigError):
        parse_sources({"fontes": {"x": _source_body(**over)}})


def test_parse_refuses_missing_personal_data_field() -> None:
    body = _source_body()
    del body["dados_pessoais"]
    with pytest.raises(ConfigError, match="dados_pessoais"):
        parse_sources({"fontes": {"x": body}})


def test_parse_refuses_missing_field() -> None:
    body = _source_body()
    del body["pool"]
    with pytest.raises(ConfigError, match="ausente"):
        parse_sources({"fontes": {"x": body}})


def test_parse_refuses_repeated_alias() -> None:
    data = {
        "fontes": {
            "x": _source_body(aliases=["a"]),
            "y": _source_body(subpasta_bruto="y", aliases=["a"]),
        }
    }
    with pytest.raises(ConfigError, match="já nomeia"):
        parse_sources(data)
    clash = {
        "fontes": {
            "x": _source_body(),
            "y": _source_body(subpasta_bruto="y", aliases=["x"]),
        }
    }
    with pytest.raises(ConfigError, match="já nomeia"):
        parse_sources(clash)


def test_source_is_hashable_value() -> None:
    assert isinstance(resolve_source("pdet"), Source)


def test_table_feeds_config_validation() -> None:
    cfg = parse_config(
        {"versao": 1, "fontes": {"pdet": {"papel": ["coletar"], "pool": "heavy-io"}}},
        known_sources=known_sources(),
        restricted_sources=restricted_sources(),
    )
    assert "pdet" in cfg.fontes


# --- Custo ----------------------------------------------------------------------


def test_costs_origin_and_parameters() -> None:
    for sid, body in _raw("costs.toml")["fontes"].items():
        assert sid in load_sources()
        assert body["origem"] in {"medido", "nao_medido"}
        assert "parametros" in body and "nota" not in body
        if body["origem"] == "nao_medido":
            assert all(
                body[k] == NOT_MEASURED
                for k in (
                    "bruto_gb",
                    "lake_gb",
                    "tempo_reconstrucao",
                    "memoria_pico_gb",
                )
            )
        else:
            assert body["parametros"].strip()


def test_no_number_without_origin() -> None:
    for cost in load_costs().values():
        numbers = (
            cost.bruto_gb,
            cost.lake_gb,
            cost.tempo_reconstrucao,
            cost.memoria_pico_gb,
        )
        if any(n is not None for n in numbers):
            assert cost.measured and cost.parametros


def test_published_measurements() -> None:
    costs = load_costs()
    # só fontes com medição completa: uma medida que não terminou não entra
    assert set(costs) == {"pdet", "rfb-cnpj"}
    assert all(cost.measured for cost in costs.values())
    assert costs["pdet"].tempo_reconstrucao == 759 * 60
    assert costs["pdet"].memoria_pico_gb == 5.4
    assert costs["rfb-cnpj"].tempo_reconstrucao == 942 * 60
    assert costs["rfb-cnpj"].parametros == "conversão, 4 workers, 10 GB"
    assert costs["pdet"].bruto_gb is None


def test_cost_of_unmeasured_and_alias() -> None:
    cost = cost_of("anac")
    assert not cost.measured
    assert cost.memoria_pico_gb is None and cost.tempo_reconstrucao is None
    assert cost_of("rfb").source == "rfb-cnpj"
    with pytest.raises(ConfigError):
        cost_of("nao-existe")


@pytest.mark.parametrize(
    ("body", "message"),
    [
        (_cost_body(memoria_pico_gb=3.0), "sem origem"),
        (_cost_body(origem="medido", parametros="2 workers"), "nenhum valor"),
        (_cost_body(origem="medido", lake_gb=1.0), "parâmetros"),
        (_cost_body(origem="estimado"), "origem"),
        (_cost_body(nota="x"), "desconhecido"),
        (_cost_body(origem="medido", parametros="a", lake_gb=-1), "positivo"),
        (_cost_body(origem="medido", parametros="a", lake_gb=True), "número"),
        (_cost_body(origem="medido", parametros="a", lake_gb="muito"), "número"),
        (
            _cost_body(origem="medido", parametros="a", tempo_reconstrucao="x"),
            "duração",
        ),
        (_cost_body(origem="medido", parametros="a", tempo_reconstrucao=0), "texto"),
    ],
)
def test_parse_costs_refuses(body: dict[str, Any], message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        parse_costs({"fontes": {"x": body}}, known={"x"})


def test_parse_costs_refuses_unknown_source() -> None:
    with pytest.raises(ConfigError, match="fora da tabela"):
        parse_costs({"fontes": {"y": _cost_body()}}, known={"x"})


def test_parse_costs_missing_field() -> None:
    body = _cost_body()
    del body["origem"]
    with pytest.raises(ConfigError, match="ausente"):
        parse_costs({"fontes": {"x": body}}, known={"x"})


# --- Higiene dos arquivos ---------------------------------------------------------

# Palavras genéricas de rascunho. Os nomes de infraestrutura não ficam neste arquivo
# público: a lista da organização (segredo HYGIENE_TERMS) cobre README e CHANGELOG
# no workflow public-hygiene.yml.
_INTERNAL = re.compile(
    r"\b(ensaio|nota|notas|plano|planos|adr|desenho|principal)\b",
    re.IGNORECASE,
)


@pytest.mark.parametrize("name", DATA)
def test_data_files_do_not_cite_internal_material(name: str) -> None:
    text = resources.files("quantilica.runner").joinpath(f"data/{name}")
    content = text.read_text(encoding="utf-8")
    assert _INTERNAL.search(content) is None
    assert "/home/" not in content and "/mnt/" not in content
    for line in content.splitlines():
        assert not re.match(r"\s*(host|pull_bruto|env|jobs|cron_names)\s*=", line)
