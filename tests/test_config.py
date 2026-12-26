"""Configuração do ``runner.toml``: uma verificação por linha da tabela de campos."""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest

from quantilica.runner.config import (
    ConfigError,
    dump_config,
    key_scope,
    load_config,
    parse_config,
)
from quantilica.runner.durations import (
    format_duration,
    format_size,
    parse_duration,
    parse_on_calendar,
    parse_size,
)

FULL: dict[str, Any] = {
    "versao": 1,
    "host": {"id": "a3f9c21b", "fuso": "America/Sao_Paulo"},
    "dados": {"recurso_deposito": "reflink"},
    "indice": {
        "quantilica": "https://index.quantilica.com/simple/",
        "base": "https://pypi.org/simple/",
        "python": "3.12",
    },
    "ledger": {"modo": "embutido"},
    "limites": {
        "timeout": "6h",
        "timeout_build": "0",
        "disco_aviso": "12 GB",
        "disco_pausa": "6 GB",
        "disco_retomada": "18 GB",
        "disco_intervalo": "15s",
        "disco_pausa_max": "1h",
        "apaga_local": False,
        "slots": {"heavy-io": 1, "cpu-analysis": 1, "network-light": 2},
        "espera": {"heavy-io": "6h", "cpu-analysis": "6h", "network-light": "2h"},
        "memoria": {
            "heavy-io": "auto",
            "cpu-analysis": "auto",
            "network-light": "1200M",
        },
    },
    "repeticao": {
        "ativa": False,
        "apos": "3h",
        "max": 2,
        "categorias": ["UPSTREAM_CONNECT", "UPSTREAM_UNAVAILABLE", "TIMEOUT"],
    },
    "replica": {"destino": "remoto:pasta"},
    "fontes": {
        "rtn": {
            "papel": ["coletar", "converter"],
            "ligada": True,
            "horario": "*-*-* 04:12:00",
            "timeout": "3h",
            "plano": "auto",
            "ambiente": {},
            "build": {
                "workers": 2,
                "memoria": "4 GB",
                "threads": 2,
                "perfil": "batch",
                "manter_acordado": False,
            },
        }
    },
}


@pytest.fixture
def raw(tmp_path: Path) -> dict[str, Any]:
    data = copy.deepcopy(FULL)
    data["dados"]["pasta"] = str(tmp_path / "dados")
    return data


def bad(raw: dict[str, Any], match: str) -> None:
    with pytest.raises(ConfigError, match=match) as info:
        parse_config(raw)
    assert info.value.exit_code == 78


# --- carga e ida e volta -------------------------------------------------------


def test_full_example_loads(raw: dict[str, Any], tmp_path: Path) -> None:
    cfg = parse_config(raw)
    assert cfg.host.id == "a3f9c21b"
    assert cfg.host.fuso == "America/Sao_Paulo"
    assert cfg.dados.bruto == tmp_path / "dados" / "bruto"
    assert cfg.limites.disco_aviso == 12_000_000_000
    assert cfg.limites.timeout == 6 * 3600
    assert cfg.limites.timeout_build is None
    assert cfg.limites.memoria["heavy-io"] == "auto"
    assert cfg.limites.memoria["network-light"] == 1_200_000_000
    assert cfg.fontes["rtn"].papel == ("coletar", "converter")
    assert cfg.fontes["rtn"].build.memoria == 4_000_000_000
    assert cfg.source_timeout("rtn") == 3 * 3600
    assert cfg.warnings == ()


def test_defaults_without_optional_tables(tmp_path: Path) -> None:
    cfg = parse_config({"versao": 1, "dados": {"pasta": str(tmp_path / "d")}})
    assert cfg.host.id == "00000000" and not cfg.host.id_explicit
    assert any("host.id" in w for w in cfg.warnings)
    assert cfg.limites.slots == {"heavy-io": 1, "cpu-analysis": 1, "network-light": 2}
    assert cfg.repeticao.ativa is False
    assert cfg.dados.recurso_deposito == "reflink"


def test_load_config_reads_file(raw: dict[str, Any], tmp_path: Path) -> None:
    path = tmp_path / "runner.toml"
    path.write_text("versao = 1\n[dados]\npasta = '" + raw["dados"]["pasta"] + "'\n")
    assert load_config(path, systemd_check=False).versao == 1


def test_load_config_reports_missing_and_broken_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="não encontrado"):
        load_config(tmp_path / "nao-existe.toml")
    broken = tmp_path / "ruim.toml"
    broken.write_text("versao = = 1")
    with pytest.raises(ConfigError, match="TOML inválido"):
        load_config(broken)


def test_dump_round_trips(raw: dict[str, Any]) -> None:
    import tomllib

    cfg = parse_config(raw)
    again = parse_config(tomllib.loads(dump_config(cfg)))
    assert again == cfg


def test_dump_round_trips_control_characters_in_text(tmp_path: Path) -> None:
    import tomllib

    nasty = 'a\rb\x01c\x7fd\te\bf\fg"h\\i\nj'
    raw = {
        "versao": 1,
        "dados": {"pasta": str(tmp_path / "d")},
        "fontes": {"x": {"papel": ["coletar"], "ambiente": {"FOO": nasty}}},
    }
    cfg = parse_config(raw)
    assert cfg.fontes["x"].ambiente["FOO"] == nasty
    again = parse_config(tomllib.loads(dump_config(cfg)))
    assert again == cfg
    assert again.fontes["x"].ambiente["FOO"] == nasty


# --- versao, chave desconhecida ------------------------------------------------


def test_versao_is_required_and_must_be_one(raw: dict[str, Any]) -> None:
    del raw["versao"]
    bad(raw, "versao")
    raw["versao"] = 0
    bad(raw, "versao")
    raw["versao"] = "1"
    bad(raw, "versao")


def test_newer_versao_asks_for_update(raw: dict[str, Any]) -> None:
    raw["versao"] = 2
    bad(raw, "versão mais nova do runner; atualize")


def test_unknown_key_suggests_the_closest(raw: dict[str, Any]) -> None:
    raw["limites"]["timout"] = "1h"
    bad(raw, r"\[limites\].*'timout'.*'timeout'")


@pytest.mark.parametrize(
    "path",
    [
        ("host",),
        ("dados",),
        ("indice",),
        ("ledger",),
        ("repeticao",),
        ("replica",),
        ("limites", "slots"),
        ("fontes", "rtn"),
        ("fontes", "rtn", "build"),
    ],
)
def test_unknown_key_in_every_table(raw: dict[str, Any], path: tuple[str, ...]) -> None:
    table = raw
    for part in path:
        table = table[part]
    table["chave_inventada"] = 1
    bad(raw, "chave desconhecida 'chave_inventada'")


def test_unknown_top_level_table(raw: dict[str, Any]) -> None:
    raw["limits"] = {}
    bad(raw, "chave desconhecida 'limits'")


# --- host ----------------------------------------------------------------------


@pytest.mark.parametrize("value", ["abc", "ABCDEF12", "xyzw1234", "a" * 33, 12345678])
def test_host_id_must_be_lowercase_hex(raw: dict[str, Any], value: Any) -> None:
    raw["host"]["id"] = value
    bad(raw, "host.id")


def test_host_id_accepts_the_range(raw: dict[str, Any]) -> None:
    for value in ("abcd", "a" * 32):
        raw["host"]["id"] = value
        assert parse_config(raw).host.id == value


def test_host_fuso_is_validated_with_zoneinfo(raw: dict[str, Any]) -> None:
    raw["host"]["fuso"] = "Marte/Olimpo"
    bad(raw, "host.fuso")
    raw["host"]["fuso"] = "UTC"
    assert parse_config(raw).host.fuso == "UTC"


# --- dados ---------------------------------------------------------------------


def test_dados_pasta_expands_home_and_env(
    raw: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("QDADOS", str(tmp_path / "x"))
    raw["dados"]["pasta"] = "~/q"
    assert parse_config(raw).dados.pasta == tmp_path / "q"
    raw["dados"]["pasta"] = "$QDADOS/y"
    assert parse_config(raw).dados.pasta == tmp_path / "x" / "y"


def test_dados_pasta_must_be_absolute_and_defined(raw: dict[str, Any]) -> None:
    raw["dados"]["pasta"] = "relativo/dados"
    bad(raw, "dados.pasta.*absoluto")
    raw["dados"]["pasta"] = "$VARIAVEL_QUE_NAO_EXISTE_NUNCA/x"
    bad(raw, "dados.pasta.*não definida")


def test_dados_pasta_existing_must_be_a_writable_folder(
    raw: dict[str, Any], tmp_path: Path
) -> None:
    file = tmp_path / "arquivo"
    file.write_text("x")
    raw["dados"]["pasta"] = str(file)
    bad(raw, "não é uma pasta")
    locked = tmp_path / "trancada"
    locked.mkdir()
    locked.chmod(0o500)
    try:
        raw["dados"]["pasta"] = str(locked)
        import os

        if os.access(locked, os.W_OK):  # executando como root
            pytest.skip("o usuário ignora permissões")
        bad(raw, "não é gravável")
    finally:
        locked.chmod(0o700)


def test_dados_pasta_broken_link_is_an_error(
    raw: dict[str, Any], tmp_path: Path
) -> None:
    link = tmp_path / "quebrado"
    link.symlink_to(tmp_path / "nada")
    raw["dados"]["pasta"] = str(link)
    bad(raw, "link quebrado")


def test_dados_subfolders_default_and_override(
    raw: dict[str, Any], tmp_path: Path
) -> None:
    raw["dados"]["trabalho"] = str(tmp_path / "outro")
    cfg = parse_config(raw)
    assert cfg.dados.bruto == tmp_path / "dados" / "bruto"
    assert cfg.dados.trabalho == tmp_path / "outro"
    assert cfg.dados.lake == tmp_path / "dados" / "lake"
    raw["dados"]["lake"] = "lake-relativo"
    bad(raw, "dados.lake.*absoluto")


@pytest.mark.parametrize("value", ["reflink", "copia", "recusar"])
def test_recurso_deposito_accepts_the_enum(raw: dict[str, Any], value: str) -> None:
    raw["dados"]["recurso_deposito"] = value
    assert parse_config(raw).dados.recurso_deposito == value


def test_recurso_deposito_rejects_other_values(raw: dict[str, Any]) -> None:
    raw["dados"]["recurso_deposito"] = "symlink"
    bad(raw, "recurso_deposito")


# --- indice, ledger ------------------------------------------------------------


def test_indice_urls_accept_https_file_and_local_http(raw: dict[str, Any]) -> None:
    for url in (
        "https://x.example/simple/",
        "file:///srv/simple/",
        "http://localhost:8080/s/",
    ):
        raw["indice"]["quantilica"] = url
        assert parse_config(raw).indice.quantilica == url


@pytest.mark.parametrize("url", ["http://x.example/simple/", "ftp://x/y", "simple"])
def test_indice_urls_reject_plain_http_and_others(
    raw: dict[str, Any], url: str
) -> None:
    raw["indice"]["base"] = url
    bad(raw, "indice.base")


@pytest.mark.parametrize("value", ["3.12", "3.13", "3.12.16"])
def test_indice_python_accepts_supported_versions(
    raw: dict[str, Any], value: str
) -> None:
    raw["indice"]["python"] = value
    assert parse_config(raw).indice.python == value


@pytest.mark.parametrize("value", ["3.11", "3.9.1", "2.7", "tres", "3"])
def test_indice_python_rejects_old_or_malformed(
    raw: dict[str, Any], value: str
) -> None:
    raw["indice"]["python"] = value
    bad(raw, "indice.python")


def test_ledger_modo_servidor_is_reserved(raw: dict[str, Any]) -> None:
    raw["ledger"]["modo"] = "servidor"
    bad(raw, "modo servidor ainda não disponível")
    raw["ledger"]["modo"] = "outro"
    bad(raw, "ledger.modo")


# --- limites -------------------------------------------------------------------


@pytest.mark.parametrize("text", ["6h", "90m", "1.5h", "30", ".5h", "2d", "10s"])
def test_timeout_accepts_the_duration_grammar(raw: dict[str, Any], text: str) -> None:
    raw["limites"]["timeout"] = text
    assert parse_config(raw).limites.timeout == parse_duration(text)


@pytest.mark.parametrize("text", ["0", "", "0h"])
def test_timeout_zero_or_empty_is_unlimited(raw: dict[str, Any], text: str) -> None:
    raw["limites"]["timeout"] = text
    raw["limites"]["timeout_build"] = text
    cfg = parse_config(raw)
    assert cfg.limites.timeout is None and cfg.limites.timeout_build is None


@pytest.mark.parametrize("text", ["6 horas", "abc", "-1h", "1h30m", "1..5h"])
def test_timeout_invalid_never_ignored(raw: dict[str, Any], text: str) -> None:
    raw["limites"]["timeout"] = text
    bad(raw, "limites.timeout")
    raw["limites"]["timeout"] = "6h"
    raw["limites"]["timeout_build"] = text
    bad(raw, "limites.timeout_build")


def test_disk_sizes_are_bytes_base_1000(raw: dict[str, Any]) -> None:
    cfg = parse_config(raw)
    assert (
        cfg.limites.disco_pausa,
        cfg.limites.disco_aviso,
        cfg.limites.disco_retomada,
    ) == (
        6_000_000_000,
        12_000_000_000,
        18_000_000_000,
    )


def test_disco_pausa_above_aviso_is_an_error(raw: dict[str, Any]) -> None:
    raw["limites"]["disco_pausa"] = "13 GB"
    bad(raw, "disco_pausa.*disco_aviso")


def test_disco_retomada_below_aviso_is_corrected_with_a_warning(
    raw: dict[str, Any],
) -> None:
    raw["limites"]["disco_retomada"] = "8 GB"
    cfg = parse_config(raw)
    assert cfg.limites.disco_retomada == cfg.limites.disco_aviso
    assert any("disco_retomada" in w and w.startswith("[Aviso]") for w in cfg.warnings)


def test_disco_retomada_equal_to_aviso_is_kept_silently(raw: dict[str, Any]) -> None:
    raw["limites"]["disco_retomada"] = "12 GB"
    assert parse_config(raw).warnings == ()


def test_disk_sizes_reject_garbage(raw: dict[str, Any]) -> None:
    raw["limites"]["disco_aviso"] = "doze"
    bad(raw, "limites.disco_aviso")


def test_disco_intervalo_and_pausa_max_minimums(raw: dict[str, Any]) -> None:
    raw["limites"]["disco_intervalo"] = "0.5s"
    bad(raw, "disco_intervalo")
    raw["limites"]["disco_intervalo"] = "0"
    bad(raw, "disco_intervalo")
    raw["limites"]["disco_intervalo"] = "1s"
    raw["limites"]["disco_pausa_max"] = "30s"
    bad(raw, "disco_pausa_max")
    raw["limites"]["disco_pausa_max"] = "1m"
    cfg = parse_config(raw)
    assert (cfg.limites.disco_intervalo, cfg.limites.disco_pausa_max) == (1.0, 60.0)


def test_apaga_local_is_bool(raw: dict[str, Any]) -> None:
    raw["limites"]["apaga_local"] = "sim"
    bad(raw, "apaga_local")
    raw["limites"]["apaga_local"] = True
    assert parse_config(raw).limites.apaga_local is True


def test_slots_per_pool(raw: dict[str, Any]) -> None:
    raw["limites"]["slots"]["heavy-io"] = 3
    assert parse_config(raw).limites.slots["heavy-io"] == 3
    for value in (0, -1, "2", True):
        raw["limites"]["slots"]["heavy-io"] = value
        bad(raw, "limites.slots.heavy-io")


def test_slots_unknown_pool_is_an_error_with_suggestion(raw: dict[str, Any]) -> None:
    raw["limites"]["slots"]["heavy-oi"] = 1
    bad(raw, "'heavy-oi'.*'heavy-io'")


def test_espera_minimum_one_minute(raw: dict[str, Any]) -> None:
    raw["limites"]["espera"]["network-light"] = "30s"
    bad(raw, "limites.espera.network-light")
    raw["limites"]["espera"]["network-light"] = "0"
    bad(raw, "limites.espera.network-light")
    raw["limites"]["espera"]["network-light"] = "1m"
    assert parse_config(raw).limites.espera["network-light"] == 60.0


def test_memoria_floor_is_256m_or_auto(raw: dict[str, Any]) -> None:
    raw["limites"]["memoria"]["network-light"] = "255M"
    bad(raw, "limites.memoria.network-light")
    raw["limites"]["memoria"]["network-light"] = "256M"
    assert parse_config(raw).limites.memoria["network-light"] == 256_000_000
    raw["limites"]["memoria"]["heavy-io"] = "automatico"
    bad(raw, "limites.memoria.heavy-io")


# --- repetição, réplica --------------------------------------------------------


def test_repeticao_fields(raw: dict[str, Any]) -> None:
    raw["repeticao"].update(ativa=True, apos="1h 30min", max=0)
    cfg = parse_config(raw)
    assert (
        cfg.repeticao.ativa
        and cfg.repeticao.apos == "1h 30min"
        and cfg.repeticao.max == 0
    )
    raw["repeticao"]["max"] = -1
    bad(raw, "repeticao.max")
    raw["repeticao"]["max"] = 2
    raw["repeticao"]["apos"] = "tres horas"
    bad(raw, "repeticao.apos")


def test_repeticao_categorias_use_the_failure_vocabulary(raw: dict[str, Any]) -> None:
    raw["repeticao"]["categorias"] = ["TIMEOUT", "LOCAL_INFRA"]
    assert parse_config(raw).repeticao.categorias == ("TIMEOUT", "LOCAL_INFRA")
    raw["repeticao"]["categorias"] = ["TIMOUT"]
    bad(raw, "categoria desconhecida 'TIMOUT'.*'TIMEOUT'")
    raw["repeticao"]["categorias"] = "TIMEOUT"
    bad(raw, "repeticao.categorias")


def test_replica_destino_shape(raw: dict[str, Any]) -> None:
    assert parse_config(raw).replica.destino == "remoto:pasta"
    raw["replica"]["destino"] = "semdoispontos"
    bad(raw, "replica.destino")


# --- fontes --------------------------------------------------------------------


def test_source_id_shape(raw: dict[str, Any]) -> None:
    raw["fontes"]["Bad_Id"] = {"papel": ["coletar"]}
    bad(raw, "fontes.Bad_Id")


def test_source_must_exist_in_the_table_or_bring_a_package(raw: dict[str, Any]) -> None:
    with pytest.raises(ConfigError, match="fonte desconhecida"):
        parse_config(raw, known_sources={"outra"})
    raw["fontes"]["rtn"]["pacote"] = "rtn-fetcher"
    assert (
        parse_config(raw, known_sources={"outra"}).fontes["rtn"].pacote == "rtn-fetcher"
    )
    del raw["fontes"]["rtn"]["pacote"]
    assert parse_config(raw, known_sources={"rtn"}).fontes["rtn"].id == "rtn"


@pytest.mark.parametrize(
    "papel", [[], ["ler"], ["coletar", "coletar"], "coletar", None]
)
def test_papel_is_a_non_empty_subset_without_repetition(
    raw: dict[str, Any], papel: Any
) -> None:
    raw["fontes"]["rtn"]["papel"] = papel
    bad(raw, "fontes.rtn.papel")


def test_papel_is_required(raw: dict[str, Any]) -> None:
    del raw["fontes"]["rtn"]["papel"]
    bad(raw, "fontes.rtn.papel")


def test_ligada_false_keeps_the_block(raw: dict[str, Any]) -> None:
    raw["fontes"]["rtn"]["ligada"] = False
    assert parse_config(raw).fontes["rtn"].ligada is False
    raw["fontes"]["rtn"]["ligada"] = "nao"
    bad(raw, "fontes.rtn.ligada")


def test_horario_subset_accepts_the_documented_forms(raw: dict[str, Any]) -> None:
    for text in (
        "*-*-* 04:12:00",
        "Mon..Fri *-*-* 06:00",
        "Sat,Sun 2026-*-01 03:30:15",
        "*-*-* */6:00:00",
        "*-*-* 04,16:00",
        "03:00",
    ):
        raw["fontes"]["rtn"]["horario"] = text
        assert parse_config(raw).fontes["rtn"].horario == text


@pytest.mark.parametrize(
    "text",
    [
        "daily",
        "*-*-* 25:00:00",
        "*-*-* 04:61",
        "Foo *-*-* 04:00",
        "*-13-* 04:00",
        "4h",
        "",
    ],
)
def test_horario_rejects_what_is_outside_the_subset(
    raw: dict[str, Any], text: str
) -> None:
    raw["fontes"]["rtn"]["horario"] = text
    bad(raw, "fontes.rtn.horario")


def test_horario_consults_the_calendar_checker(raw: dict[str, Any]) -> None:
    raw["fontes"]["rtn"]["horario"] = "*-*-* 04:12:00"
    with pytest.raises(ConfigError, match="recusou"):
        parse_config(raw, calendar_check=lambda text: f"recusou {text}")
    seen: list[str] = []
    parse_config(raw, calendar_check=lambda text: seen.append(text))
    assert seen == ["*-*-* 04:12:00"]


@pytest.mark.systemd
def test_horario_is_checked_by_systemd_analyze(
    raw: dict[str, Any], tmp_path: Path
) -> None:
    import shutil

    if shutil.which("systemd-analyze") is None:
        pytest.skip("sem systemd-analyze")
    from quantilica.runner.config import systemd_calendar_check

    assert systemd_calendar_check("*-*-* 04:12:00") is None
    assert systemd_calendar_check("*-*-* 99:99:99") is not None


def test_source_timeout_inherits_or_overrides(raw: dict[str, Any]) -> None:
    del raw["fontes"]["rtn"]["timeout"]
    cfg = parse_config(raw)
    assert cfg.source_timeout("rtn") == 6 * 3600
    raw["fontes"]["rtn"]["timeout"] = "0"
    assert parse_config(raw).source_timeout("rtn") is None
    raw["fontes"]["rtn"]["timeout"] = "tres"
    bad(raw, "fontes.rtn.timeout")


def test_plano_enum(raw: dict[str, Any]) -> None:
    raw["fontes"]["rtn"]["plano"] = "desligado"
    assert parse_config(raw).fontes["rtn"].plano == "desligado"
    raw["fontes"]["rtn"]["plano"] = "talvez"
    bad(raw, "fontes.rtn.plano")


def test_ambiente_names_and_secret_markers(raw: dict[str, Any]) -> None:
    raw["fontes"]["rtn"]["ambiente"] = {"FETCH_LIMITE": "10"}
    assert parse_config(raw).fontes["rtn"].ambiente == {"FETCH_LIMITE": "10"}
    for name in (
        "minuscula",
        "1ABC",
        "DB_PASSWORD",
        "API_TOKEN",
        "SEGREDO_SECRET",
        "CHAVE_KEY",
        "DB_URI",
        "X_URL",
        "SENHA_X",
        "P_PASSWD",
    ):
        raw["fontes"]["rtn"]["ambiente"] = {name: "x"}
        bad(raw, "fontes.rtn.ambiente")
    raw["fontes"]["rtn"]["ambiente"] = {"OK": 1}
    bad(raw, "fontes.rtn.ambiente.OK")


def test_pool_and_pacote(raw: dict[str, Any]) -> None:
    raw["fontes"]["rtn"].update(pool="heavy-io", pacote="rtn-fetcher")
    cfg = parse_config(raw)
    assert (cfg.fontes["rtn"].pool, cfg.fontes["rtn"].pacote) == (
        "heavy-io",
        "rtn-fetcher",
    )
    raw["fontes"]["rtn"]["pool"] = "gigante"
    bad(raw, "fontes.rtn.pool")
    raw["fontes"]["rtn"]["pool"] = "heavy-io"
    raw["fontes"]["rtn"]["pacote"] = "-ruim-"
    bad(raw, "fontes.rtn.pacote")


def test_ca_bundle_must_be_a_readable_file(raw: dict[str, Any], tmp_path: Path) -> None:
    pem = tmp_path / "ca.pem"
    pem.write_text("x")
    raw["fontes"]["rtn"]["ca_bundle"] = str(pem)
    assert parse_config(raw).fontes["rtn"].ca_bundle == pem
    raw["fontes"]["rtn"]["ca_bundle"] = str(tmp_path / "falta.pem")
    bad(raw, "fontes.rtn.ca_bundle")
    raw["fontes"]["rtn"]["ca_bundle"] = str(tmp_path)
    bad(raw, "fontes.rtn.ca_bundle")


def test_restricted_source_requires_the_acceptance(raw: dict[str, Any]) -> None:
    with pytest.raises(ConfigError, match="aceite_restricao") as info:
        parse_config(raw, restricted_sources={"rtn"})
    assert info.value.exit_code == 78
    raw["fontes"]["rtn"]["aceite_restricao"] = True
    assert parse_config(raw, restricted_sources={"rtn"}).fontes["rtn"].aceite_restricao
    parse_config(raw)  # sem restrição conhecida, a ausência não é erro


def test_build_fields(raw: dict[str, Any]) -> None:
    build = parse_config(raw).fontes["rtn"].build
    assert (build.workers, build.threads, build.perfil, build.manter_acordado) == (
        2,
        2,
        "batch",
        False,
    )
    raw["fontes"]["rtn"]["build"]["manter_acordado"] = True
    assert parse_config(raw).fontes["rtn"].build.manter_acordado is True
    for key, value in (
        ("workers", 0),
        ("threads", 0),
        ("memoria", "muito"),
        ("perfil", ""),
        ("manter_acordado", "sim"),
    ):
        broken = copy.deepcopy(raw)
        broken["fontes"]["rtn"]["build"][key] = value
        bad(broken, f"fontes.rtn.build.{key}")


# --- key_scope -----------------------------------------------------------------


def test_key_scope_is_sorted_and_complete(raw: dict[str, Any]) -> None:
    raw["fontes"] = {
        "zeta": {"papel": ["coletar"]},
        "alfa": {"papel": ["converter", "coletar"], "ligada": False},
        "meio": {"papel": ["converter"], "ligada": False},
    }
    cfg = parse_config(raw)
    assert key_scope(cfg) == (("alfa", "zeta"), ("alfa", "meio"))


def test_key_scope_without_sources_is_empty(raw: dict[str, Any]) -> None:
    raw["fontes"] = {}
    assert key_scope(parse_config(raw)) == ((), ())


# --- durations -----------------------------------------------------------------


def test_parse_duration_units() -> None:
    assert parse_duration("90") == 90
    assert parse_duration("1.5h") == 5400
    assert parse_duration("2d") == 172800
    assert parse_duration(" 10m ") == 600
    assert parse_duration("") is None and parse_duration("0") is None
    assert parse_duration(30) == 30.0
    for text in ("1h30m", "abc", "-5", "1e3"):
        with pytest.raises(ValueError):
            parse_duration(text)


def test_parse_size_bases() -> None:
    assert parse_size("12 GB") == 12 * 10**9
    assert parse_size("1200M") == 1200 * 10**6
    assert parse_size("4 GiB") == 4 * 2**30
    assert parse_size("512") == 512
    assert parse_size(2048) == 2048
    for text in ("", "GB", "12 XB", "1.5", "-1 GB", "12 Gi B"):
        with pytest.raises(ValueError):
            parse_size(text)


def test_format_round_trip() -> None:
    for seconds in (None, 45.0, 90.0, 5400.0, 21600.0, 172800.0, 1.5):
        text = "0" if seconds is None else format_duration(seconds)
        assert parse_duration(text) == seconds
    for size in (0, 999, 12345, 1_000, 12_000_000_000, 1_200_000_000, 3 * 10**12):
        assert parse_size(format_size(size)) == size


def test_parse_on_calendar_normalizes_spaces() -> None:
    assert parse_on_calendar("  Mon   *-*-*  04:00 ") == "Mon *-*-* 04:00"


# --- fonte desligada -----------------------------------------------------------


def _off_source(tmp_path: Path, **extra: Any) -> dict[str, Any]:
    return {
        "versao": 1,
        "dados": {"pasta": str(tmp_path / "d")},
        "fontes": {"x": {"papel": ["coletar"], "ligada": False, **extra}},
    }


def test_disabled_source_needs_neither_a_known_name_nor_the_acceptance(
    tmp_path: Path,
) -> None:
    cfg = parse_config(
        _off_source(tmp_path), known_sources=(), restricted_sources=("x",)
    )
    assert cfg.fontes["x"].ligada is False
    assert cfg.fontes["x"].aceite_restricao is False


def test_enabled_source_still_needs_both(tmp_path: Path) -> None:
    raw = _off_source(tmp_path)
    raw["fontes"]["x"]["ligada"] = True
    with pytest.raises(ConfigError, match="desconhecida"):
        parse_config(raw, known_sources=())
    with pytest.raises(ConfigError, match="aceite_restricao"):
        parse_config(raw, known_sources=("x",), restricted_sources=("x",))


def test_disabled_source_still_has_its_shape_validated(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="papel"):
        parse_config(
            {
                "versao": 1,
                "dados": {"pasta": str(tmp_path / "d")},
                "fontes": {"x": {"papel": [], "ligada": False}},
            },
            known_sources=(),
        )
    with pytest.raises(ConfigError, match="aceite_restricao"):
        parse_config(_off_source(tmp_path, aceite_restricao="sim"), known_sources=())
