"""Unidades do systemd: texto gerado, limites por fonte e idempotência."""

from __future__ import annotations

import ast
import os
import shutil
import subprocess
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from quantilica.runner import units
from quantilica.runner.config import ConfigError, RunnerConfig, parse_config
from quantilica.runner.failure import build_systemd_run_argv
from quantilica.runner.units import (
    END_MARGIN_SECONDS,
    HEADER,
    STREAM_DRAIN_SECONDS,
    default_schedule,
    generate_units,
    timeout_start_seconds,
    unit_properties,
)

GIB = 2**30
TOTAL = 64 * GIB


def meminfo(total: int = TOTAL) -> Callable[[], int]:
    return lambda: total


def make_cfg(tmp_path: Path, **over: Any) -> RunnerConfig:
    raw: dict[str, Any] = {
        "versao": 1,
        "host": {"id": "a3f9c21b"},
        "dados": {"pasta": str(tmp_path / "dados")},
        "fontes": {
            "pdet": {"papel": ["coletar"], "horario": "*-*-* 04:12:00"},
            "rtn": {"papel": ["coletar"]},
        },
    }
    raw.update(over)
    return parse_config(raw, known_sources=None, restricted_sources=())


def generate(cfg: RunnerConfig, dest: Path, **kwargs: Any) -> list[Path]:
    return generate_units(
        cfg,
        dest,
        executable=Path("/opt/ger/atual/venv/bin/quantilica"),
        config_path=Path("/etc/q/runner.toml"),
        meminfo=kwargs.pop("meminfo", meminfo()),
        cpus=kwargs.pop("cpus", lambda: 8),
        **kwargs,
    )


def with_source(cfg: RunnerConfig, sid: str, **changes: Any) -> RunnerConfig:
    fontes = dict(cfg.fontes)
    fontes[sid] = replace(fontes[sid], **changes)
    return replace(cfg, fontes=fontes)


# --- Texto ---------------------------------------------------------------------


def test_template_text(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate(make_cfg(tmp_path), dest)
    assert (dest / "quantilica-runner@.service").read_text() == (
        f"{HEADER}\n"
        "[Unit]\n"
        "Description=Quantilica runner: %i\n"
        "\n"
        "[Service]\n"
        "Type=oneshot\n"
        "ExecStart=/opt/ger/atual/venv/bin/quantilica runner run %i\n"
        "Environment=QUANTILICA_RUNNER_CONFIG=/etc/q/runner.toml\n"
        "Environment=LANG=C.UTF-8\n"
        "TimeoutStopSec=600\n"
        "KillMode=control-group\n"
        "KillSignal=SIGTERM\n"
        "SendSIGKILL=yes\n"
        "OOMPolicy=continue\n"
        "SuccessExitStatus=3 20 75\n"
        "SyslogIdentifier=quantilica-runner\n"
    )


def test_paths_with_spaces_and_percent_are_quoted(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate_units(
        make_cfg(tmp_path),
        dest,
        executable=Path("/opt/meu dir/q%x"),
        config_path=Path("/etc/meu dir/r.toml"),
        meminfo=meminfo(),
    )
    text = (dest / "quantilica-runner@.service").read_text()
    assert 'ExecStart="/opt/meu dir/q%%x" runner run %i' in text
    assert 'Environment="QUANTILICA_RUNNER_CONFIG=/etc/meu dir/r.toml"' in text


def test_timer_text_and_zone_suffix(tmp_path: Path) -> None:
    cfg = make_cfg(tmp_path, host={"id": "a3f9c21b", "fuso": "America/Sao_Paulo"})
    dest = tmp_path / "u"
    generate(cfg, dest)
    assert (dest / "quantilica-runner@pdet.timer").read_text() == (
        f"{HEADER}\n"
        "[Unit]\n"
        "Description=Quantilica runner, horário de pdet\n"
        "\n"
        "[Timer]\n"
        "OnCalendar=*-*-* 04:12:00 America/Sao_Paulo\n"
        "Persistent=true\n"
        "AccuracySec=1min\n"
        "RandomizedDelaySec=0\n"
        "Unit=quantilica-runner@pdet.service\n"
        "\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )


def test_timer_without_zone_has_no_suffix(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate(make_cfg(tmp_path), dest)
    text = (dest / "quantilica-runner@pdet.timer").read_text()
    assert "OnCalendar=*-*-* 04:12:00\n" in text


def test_default_schedule_is_stable_and_spread() -> None:
    first = default_schedule("a3f9c21b", "rtn", "daily")
    assert first == default_schedule("a3f9c21b", "rtn", "daily")
    other = {default_schedule(f"{n:08x}", "rtn", "daily") for n in range(40)}
    assert len(other) > 10
    for text in other:
        date, clock = text.split()
        assert date == "*-*-*"
        hour, minute, second = clock.split(":")
        assert 2 <= int(hour) <= 5 and 0 <= int(minute) < 60 and second == "00"


@pytest.mark.parametrize(
    ("cadence", "pattern"),
    [
        ("daily", r"^\*-\*-\* "),
        (None, r"^\*-\*-\* "),
        ("irregular", r"^\*-\*-\* "),
        ("weekly", r"^(Mon|Tue|Wed|Thu|Fri|Sat|Sun) \*-\*-\* "),
        ("weekdays", r"^Mon\.\.Fri \*-\*-\* "),
        ("monthly", r"^\*-\*-(0[1-9]|1[0-9]|2[0-8]) "),
    ],
)
def test_default_schedule_by_cadence(cadence: str | None, pattern: str) -> None:
    import re

    assert re.match(pattern, default_schedule("a3f9c21b", "x", cadence))


def test_source_without_horario_uses_derived_schedule(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate(make_cfg(tmp_path), dest)
    text = (dest / "quantilica-runner@rtn.timer").read_text()
    derived = default_schedule("a3f9c21b", "rtn", None)
    # rtn está na tabela de fontes: a cadência vem de lá
    from quantilica.runner.sources import load_sources

    expected = default_schedule("a3f9c21b", "rtn", load_sources()["rtn"].cadencia)
    assert f"OnCalendar={expected}\n" in text
    assert derived  # a derivação sem cadência também existe


def test_readme_lists_activation_commands(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate(make_cfg(tmp_path), dest)
    text = (dest / "LEIAME-unidades.txt").read_text()
    assert "systemctl --user daemon-reload" in text
    assert (
        "systemctl --user enable --now quantilica-runner@pdet.timer "
        "quantilica-runner@rtn.timer"
    ) in text


# --- Limites -------------------------------------------------------------------


def test_limits_conf_content(tmp_path: Path) -> None:
    cfg = make_cfg(tmp_path)
    cfg = with_source(cfg, "pdet", ambiente={"B_VAR": "um dois", "A_VAR": "100%"})
    dest = tmp_path / "u"
    generate(cfg, dest)
    text = (dest / "quantilica-runner@pdet.service.d" / "limites.conf").read_text()
    lines = text.splitlines()
    assert lines[:2] == [HEADER, "[Service]"]
    assert lines[2].startswith("MemoryMax=")
    assert lines[3].startswith("TimeoutStartSec=")
    assert lines[4:] == ["Environment=A_VAR=100%%", 'Environment="B_VAR=um dois"']


def test_memory_max_converts_decimal_and_binary_units(tmp_path: Path) -> None:
    cfg = make_cfg(tmp_path, limites={"memoria": {"network-light": "1200M"}})
    props = unit_properties(cfg, "rtn", meminfo=meminfo())
    assert props["MemoryMax"] == str(1_200_000_000)
    cfg = make_cfg(tmp_path, limites={"memoria": {"network-light": "2 GiB"}})
    assert unit_properties(cfg, "rtn", meminfo=meminfo())["MemoryMax"] == str(2 * GIB)


def test_memory_auto_uses_share_of_total(tmp_path: Path) -> None:
    cfg = make_cfg(
        tmp_path,
        limites={"slots": {"heavy-io": 1, "cpu-analysis": 2}},
        fontes={"pdet": {"papel": ["coletar"], "pool": "heavy-io"}},
    )
    props = unit_properties(cfg, "pdet", meminfo=meminfo(60 * GIB))
    assert props["MemoryMax"] == str(15 * GIB)  # 60 GiB x 0,75 / 3


def test_memory_auto_has_floor_and_rounds_to_mib(tmp_path: Path) -> None:
    cfg = make_cfg(
        tmp_path, fontes={"pdet": {"papel": ["coletar"], "pool": "heavy-io"}}
    )
    assert unit_properties(cfg, "pdet", meminfo=meminfo(2 * GIB))["MemoryMax"] == str(
        GIB
    )
    odd = 10 * GIB + 12345
    value = int(unit_properties(cfg, "pdet", meminfo=meminfo(odd))["MemoryMax"])
    assert value % 2**20 == 0
    assert value == int(odd * 0.75 / 2) // 2**20 * 2**20


def _converter(tmp_path: Path, **build: Any) -> RunnerConfig:
    return make_cfg(
        tmp_path,
        limites={"memoria": {"network-light": "1200M"}},
        fontes={"rtn": {"papel": ["coletar", "converter"], "build": build}},
    )


def test_converter_memory_covers_workers_times_memory_plus_margin(
    tmp_path: Path,
) -> None:
    cfg = _converter(tmp_path, workers=2, memoria="4 GB")
    props = unit_properties(cfg, "rtn", meminfo=meminfo())
    assert props["MemoryMax"] == str(2 * 4_000_000_000 + 2 * GIB)


def test_converter_keeps_pool_memory_when_larger(tmp_path: Path) -> None:
    cfg = make_cfg(
        tmp_path,
        limites={"memoria": {"network-light": "30 GiB"}},
        fontes={
            "rtn": {
                "papel": ["coletar", "converter"],
                "build": {"workers": 1, "memoria": "1 GB"},
            }
        },
    )
    assert unit_properties(cfg, "rtn", meminfo=meminfo())["MemoryMax"] == str(30 * GIB)


def test_collect_only_source_ignores_build_block(tmp_path: Path) -> None:
    cfg = make_cfg(
        tmp_path,
        limites={"memoria": {"network-light": "1200M"}},
        fontes={
            "rtn": {"papel": ["coletar"], "build": {"workers": 8, "memoria": "40 GB"}}
        },
    )
    assert unit_properties(cfg, "rtn", meminfo=meminfo())["MemoryMax"] == str(
        1_200_000_000
    )


def test_converter_profile_fills_missing_values(tmp_path: Path) -> None:
    cfg = _converter(tmp_path, perfil="monolithic")
    props = unit_properties(cfg, "rtn", meminfo=meminfo(200 * GIB))
    assert props["MemoryMax"] == str(64_000_000_000 + 2 * GIB)
    cfg = _converter(tmp_path, perfil="96gb-monolithic")
    props = unit_properties(cfg, "rtn", meminfo=meminfo(200 * GIB))
    assert props["MemoryMax"] == str(64_000_000_000 + 2 * GIB)


def test_converter_workers_default_follows_cpu_count(tmp_path: Path) -> None:
    cfg = _converter(tmp_path, memoria="2 GB")
    props = unit_properties(cfg, "rtn", meminfo=meminfo(), cpus=lambda: 16)
    assert props["MemoryMax"] == str(4 * 2_000_000_000 + 2 * GIB)
    props = unit_properties(cfg, "rtn", meminfo=meminfo(), cpus=lambda: 2)
    assert props["MemoryMax"] == str(1 * 2_000_000_000 + 2 * GIB)


def test_converter_without_known_build_memory_keeps_pool_floor(
    tmp_path: Path,
) -> None:
    cfg = _converter(tmp_path, workers=3)
    assert unit_properties(cfg, "rtn", meminfo=meminfo())["MemoryMax"] == str(
        1_200_000_000
    )


def test_over_ninety_percent_is_a_config_error_naming_source(tmp_path: Path) -> None:
    cfg = _converter(tmp_path, workers=4, memoria="10 GB")
    with pytest.raises(ConfigError) as info:
        unit_properties(cfg, "rtn", meminfo=meminfo(40 * GIB))
    message = str(info.value)
    assert "rtn" in message and "workers" in message and "memoria" in message
    assert info.value.exit_code == 78


def test_exactly_at_ninety_percent_is_accepted(tmp_path: Path) -> None:
    total = 100 * GIB
    ceiling = int(total * 0.9)
    cfg = make_cfg(tmp_path, limites={"memoria": {"network-light": ceiling}})
    assert unit_properties(cfg, "rtn", meminfo=meminfo(total))["MemoryMax"] == str(
        ceiling
    )
    cfg = make_cfg(tmp_path, limites={"memoria": {"network-light": ceiling + 1}})
    with pytest.raises(ConfigError):
        unit_properties(cfg, "rtn", meminfo=meminfo(total))


def test_generate_writes_nothing_when_a_source_exceeds_the_ceiling(
    tmp_path: Path,
) -> None:
    cfg = _converter(tmp_path, workers=4, memoria="10 GB")
    dest = tmp_path / "u"
    with pytest.raises(ConfigError):
        generate(cfg, dest, meminfo=meminfo(40 * GIB))
    assert not dest.exists()


# --- TimeoutStartSec contra as constantes --------------------------------------


def test_timeout_start_sum_matches_constants(tmp_path: Path) -> None:
    cfg = make_cfg(
        tmp_path,
        limites={"timeout": "6h"},
        fontes={
            "pdet": {"papel": ["coletar"], "pool": "heavy-io"},
            "rtn": {"papel": ["coletar"], "pool": "network-light", "timeout": "2h"},
        },
    )
    heavy = cfg.limites.espera["heavy-io"] + 6 * 3600
    light = cfg.limites.espera["network-light"] + 2 * 3600
    extra = 2 * 3600 + STREAM_DRAIN_SECONDS + END_MARGIN_SECONDS
    assert timeout_start_seconds(cfg, cfg.fontes["pdet"]) == heavy + extra
    assert timeout_start_seconds(cfg, cfg.fontes["rtn"]) == light + extra
    assert extra == 7200 + 600 + 1800 == 9600
    assert heavy + extra == 6 * 3600 + 21600 + 9600
    assert light + extra == 2 * 3600 + 7200 + 9600


def test_constants_have_expected_values() -> None:
    assert STREAM_DRAIN_SECONDS == 600
    assert END_MARGIN_SECONDS == 1800


def test_timeout_start_adds_conversion_wait_and_build_timeout(tmp_path: Path) -> None:
    cfg = make_cfg(
        tmp_path,
        limites={"timeout": "1h", "timeout_build": "5h"},
        fontes={"rtn": {"papel": ["coletar", "converter"]}},
    )
    source = cfg.fontes["rtn"]
    base = (
        cfg.limites.espera["network-light"]
        + 2 * cfg.limites.disco_pausa_max
        + 3600
        + STREAM_DRAIN_SECONDS
        + END_MARGIN_SECONDS
    )
    assert timeout_start_seconds(cfg, source) == (
        base + cfg.limites.espera["cpu-analysis"] + 5 * 3600
    )
    props = unit_properties(cfg, "rtn", meminfo=meminfo())
    assert props["TimeoutStartSec"] == str(
        int(base + cfg.limites.espera["cpu-analysis"] + 18000)
    )


def test_converter_only_source_does_not_wait_for_collection(tmp_path: Path) -> None:
    cfg = make_cfg(
        tmp_path,
        limites={"timeout_build": "5h"},
        fontes={"rtn": {"papel": ["converter"]}},
    )
    assert timeout_start_seconds(cfg, cfg.fontes["rtn"]) == (
        END_MARGIN_SECONDS + cfg.limites.espera["cpu-analysis"] + 5 * 3600
    )


def test_no_timeout_means_infinity(tmp_path: Path) -> None:
    cfg = make_cfg(tmp_path, limites={"timeout": "0"})
    assert unit_properties(cfg, "rtn", meminfo=meminfo())["TimeoutStartSec"] == (
        "infinity"
    )
    # conversão sem limite (o padrão de timeout_build) também
    cfg = make_cfg(tmp_path, fontes={"rtn": {"papel": ["coletar", "converter"]}})
    assert cfg.limites.timeout_build is None
    assert unit_properties(cfg, "rtn", meminfo=meminfo())["TimeoutStartSec"] == (
        "infinity"
    )


def test_source_timeout_overrides_global(tmp_path: Path) -> None:
    cfg = make_cfg(
        tmp_path,
        limites={"timeout": "6h"},
        fontes={"rtn": {"papel": ["coletar"], "timeout": "0"}},
    )
    assert unit_properties(cfg, "rtn", meminfo=meminfo())["TimeoutStartSec"] == (
        "infinity"
    )


# --- unit_properties -----------------------------------------------------------


def test_unit_properties_keys_and_fixed_values(tmp_path: Path) -> None:
    props = unit_properties(make_cfg(tmp_path), "rtn", meminfo=meminfo())
    assert set(props) == {
        "MemoryMax",
        "TimeoutStartSec",
        "OOMPolicy",
        "KillMode",
        "KillSignal",
        "TimeoutStopSec",
        "SuccessExitStatus",
    }
    assert props["OOMPolicy"] == "continue"
    assert props["KillMode"] == "control-group"
    assert props["KillSignal"] == "SIGTERM"
    assert props["TimeoutStopSec"] == "600"
    assert props["SuccessExitStatus"] == "3 20 75"


def test_unit_properties_match_written_limits_and_feed_the_retry(
    tmp_path: Path,
) -> None:
    cfg = _converter(tmp_path, workers=2, memoria="4 GB")
    dest = tmp_path / "u"
    generate(cfg, dest)
    props = unit_properties(cfg, "rtn", meminfo=meminfo(), cpus=lambda: 8)
    text = (dest / "quantilica-runner@rtn.service.d" / "limites.conf").read_text()
    assert f"MemoryMax={props['MemoryMax']}\n" in text
    assert f"TimeoutStartSec={props['TimeoutStartSec']}\n" in text
    argv = build_systemd_run_argv(
        "3h", "quantilica-runner-retry-rtn", {}, ["q", "runner", "run", "rtn"], props
    )
    assert f"MemoryMax={props['MemoryMax']}" in argv
    assert "OOMPolicy=continue" in argv


def test_unit_properties_unknown_source(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="nada"):
        unit_properties(make_cfg(tmp_path), "nada", meminfo=meminfo())


# --- Configuração recusada -----------------------------------------------------


def test_secret_in_environment_is_refused(tmp_path: Path) -> None:
    cfg = with_source(make_cfg(tmp_path), "pdet", ambiente={"DB_PASSWORD": "x"})
    with pytest.raises(ConfigError, match="segredo"):
        generate(cfg, tmp_path / "u")
    cfg = with_source(make_cfg(tmp_path), "pdet", ambiente={"A": "a\nb"})
    with pytest.raises(ConfigError, match="controle"):
        generate(cfg, tmp_path / "u")


def test_restricted_source_needs_acceptance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(units, "restricted_sources", lambda: frozenset({"rtn"}))
    with pytest.raises(ConfigError, match="aceite_restricao"):
        generate(make_cfg(tmp_path), tmp_path / "u")
    cfg = with_source(make_cfg(tmp_path), "rtn", aceite_restricao=True)
    generate(cfg, tmp_path / "u")


# --- Idempotência e remoção ----------------------------------------------------


def test_generate_is_idempotent_and_does_not_touch_unchanged_files(
    tmp_path: Path,
) -> None:
    cfg = make_cfg(tmp_path)
    dest = tmp_path / "u"
    files = generate(cfg, dest)
    before = {f: f.stat().st_mtime_ns for f in files}
    inodes = {f: f.stat().st_ino for f in files}
    assert generate(cfg, dest) == files
    assert {f: f.stat().st_mtime_ns for f in files} == before
    assert {f: f.stat().st_ino for f in files} == inodes
    assert not [p for p in dest.iterdir() if p.name.startswith(".")]


def test_changed_config_rewrites_atomically(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate(make_cfg(tmp_path), dest)
    cfg = with_source(make_cfg(tmp_path), "pdet", horario="*-*-* 05:00:00")
    generate(cfg, dest)
    assert (
        "OnCalendar=*-*-* 05:00:00\n"
        in (dest / "quantilica-runner@pdet.timer").read_text()
    )


def test_removed_source_loses_only_generated_files(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate(make_cfg(tmp_path), dest)
    foreign = dest / "quantilica-runner@alheia.timer"
    foreign.write_text("[Timer]\nOnCalendar=daily\n")
    (dest / "quantilica-runner@alheia.service.d").mkdir()
    (dest / "quantilica-runner@alheia.service.d" / "limites.conf").write_text("x\n")
    (dest / "outra.service").write_text("[Service]\n")
    cfg = make_cfg(tmp_path, fontes={"pdet": {"papel": ["coletar"]}})
    generate(cfg, dest)
    assert not (dest / "quantilica-runner@rtn.timer").exists()
    assert not (dest / "quantilica-runner@rtn.service.d").exists()
    assert (dest / "quantilica-runner@pdet.timer").exists()
    assert foreign.read_text() == "[Timer]\nOnCalendar=daily\n"
    assert (dest / "quantilica-runner@alheia.service.d" / "limites.conf").exists()
    assert (dest / "outra.service").exists()


def test_disabled_source_is_removed_but_block_is_kept(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate(make_cfg(tmp_path), dest)
    cfg = with_source(make_cfg(tmp_path), "rtn", ligada=False)
    files = generate(cfg, dest)
    assert not (dest / "quantilica-runner@rtn.timer").exists()
    assert all("rtn" not in f.name for f in files)
    assert (
        "quantilica-runner@rtn.timer" not in (dest / "LEIAME-unidades.txt").read_text()
    )


def test_stale_folder_with_foreign_files_survives(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    generate(make_cfg(tmp_path), dest)
    mine = dest / "quantilica-runner@rtn.service.d"
    (mine / "extra.conf").write_text("[Service]\nNice=5\n")
    generate(make_cfg(tmp_path, fontes={"pdet": {"papel": ["coletar"]}}), dest)
    assert not (mine / "limites.conf").exists()
    assert (mine / "extra.conf").read_text() == "[Service]\nNice=5\n"


def test_existing_foreign_file_is_never_overwritten(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    dest.mkdir()
    (dest / "quantilica-runner@pdet.timer").write_text("meu\n")
    with pytest.raises(ConfigError, match="não foi gerado"):
        generate(make_cfg(tmp_path), dest)
    assert (dest / "quantilica-runner@pdet.timer").read_text() == "meu\n"


def test_returned_files_exist_and_are_readable(tmp_path: Path) -> None:
    dest = tmp_path / "u"
    files = generate(make_cfg(tmp_path), dest)
    assert {f.name for f in files} == {
        "quantilica-runner@.service",
        "quantilica-runner@pdet.timer",
        "limites.conf",
        "quantilica-runner@rtn.timer",
        "LEIAME-unidades.txt",
    }
    assert all(f.is_file() and os.access(f, os.R_OK) for f in files)


# --- Nada chama o systemd ------------------------------------------------------


def test_generation_never_runs_a_program(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("gerar unidades não pode iniciar processo")

    for name in ("run", "Popen", "call", "check_call", "check_output"):
        monkeypatch.setattr(subprocess, name, refuse)
    monkeypatch.setattr(os, "system", refuse)
    generate(make_cfg(tmp_path), tmp_path / "u")


def test_module_does_not_import_process_apis() -> None:
    tree = ast.parse(Path(units.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
    assert not imported & {"subprocess", "shlex", "pty", "multiprocessing"}
    calls = {
        n.func.attr
        for n in ast.walk(tree)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
    }
    assert not calls & {"system", "popen", "spawn", "execv", "Popen"}


# --- meminfo -------------------------------------------------------------------


def test_read_meminfo_parses_kib(tmp_path: Path) -> None:
    path = tmp_path / "meminfo"
    path.write_text("MemTotal:       2048 kB\nMemFree:  10 kB\n")
    assert units.read_meminfo(path) == 2048 * 1024
    path.write_text("MemFree: 10 kB\n")
    with pytest.raises(ConfigError):
        units.read_meminfo(path)


# --- Verificação pelo systemd --------------------------------------------------


@pytest.mark.systemd
def test_systemd_analyze_verify_accepts_generated_units(tmp_path: Path) -> None:
    exe = shutil.which("systemd-analyze")
    if exe is None:
        pytest.skip("sem systemd-analyze")
    fake = tmp_path / "bin" / "quantilica"
    fake.parent.mkdir()
    fake.write_text("#!/bin/sh\nexit 0\n")
    fake.chmod(0o755)
    cfg = make_cfg(
        tmp_path,
        host={"id": "a3f9c21b", "fuso": "America/Sao_Paulo"},
        fontes={
            "pdet": {"papel": ["coletar"], "horario": "*-*-* 04:12:00"},
            "rtn": {"papel": ["coletar", "converter"], "ambiente": {"X_Y": "a b"}},
        },
        limites={"timeout_build": "5h"},
    )
    dest = tmp_path / "u"
    files = generate_units(
        cfg, dest, executable=fake, config_path=tmp_path / "runner.toml",
        meminfo=meminfo(),
    )  # fmt: skip
    targets = [
        str(f) for f in files if f.suffix in (".timer",) or f.name.endswith("@.service")
    ]
    result = subprocess.run(
        [exe, "--user", "verify", *targets],
        capture_output=True,
        text=True,
        timeout=60,
        cwd=tmp_path,
    )
    assert result.returncode == 0, result.stderr


def test_timeout_start_follows_the_configured_disk_pause(tmp_path: Path) -> None:
    def total(pause: str) -> int:
        cfg = make_cfg(
            tmp_path,
            limites={"timeout": "6h", "disco_pausa_max": pause},
            fontes={"rtn": {"papel": ["coletar"], "pool": "network-light"}},
        )
        seconds = timeout_start_seconds(cfg, cfg.fontes["rtn"])
        assert seconds is not None
        return seconds

    assert total("3h") - total("1h") == 2 * 2 * 3600


def test_default_build_limits_split_the_pool_memory_between_workers() -> None:
    from quantilica.runner.units import _pool_memory as pool_memory
    from quantilica.runner.units import _pool_of, default_build_limits

    cfg = parse_config(
        {
            "versao": 1,
            "host": {"id": "a3f9c21b"},
            "dados": {"pasta": "/d"},
            "fontes": {"rtn": {"papel": ["converter"]}},
        }
    )
    total = 64 * 2**30
    limits = default_build_limits(cfg, cfg.fontes["rtn"], total, lambda: 8)
    assert limits is not None
    workers, per_worker = limits
    assert workers == 4
    assert (
        0 < workers * per_worker <= pool_memory(cfg, _pool_of(cfg.fontes["rtn"]), total)
    )
    only_collect = parse_config(
        {
            "versao": 1,
            "host": {"id": "a3f9c21b"},
            "dados": {"pasta": "/d"},
            "fontes": {"rtn": {"papel": ["coletar"]}},
        }
    )
    assert (
        default_build_limits(only_collect, only_collect.fontes["rtn"], total, lambda: 8)
        is None
    )
