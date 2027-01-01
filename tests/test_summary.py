"""Resumo da rodada, histórico, logs e códigos de saída."""

from __future__ import annotations

import json
import os
import signal
from datetime import UTC, datetime
from pathlib import Path

import pytest

from quantilica.runner.paths import Folders, ensure_folders
from quantilica.runner.run import exitcodes
from quantilica.runner.run.summary import (
    HISTORY_FIELDS,
    Summary,
    append_history,
    apply_retention,
    collection_block,
    finish_log,
    limit_errors,
    read_summary,
    record,
    utc_text,
    with_result,
    write_json_atomic,
    write_summary,
)

EXPECTED_KEYS = [
    "versao", "run_uid", "fonte", "host_id", "geracao", "runner", "papeis",
    "resultado", "exit_code", "sinal", "classe", "iniciada_em", "terminada_em",
    "fila_segundos", "duracao_segundos", "pool", "modo_de_plano", "retomada",
    "tentativa", "etapas", "coleta", "registro", "visao", "build", "recursos",
    "degradacoes", "repeticao", "log",
]  # fmt: skip


def _folders(tmp_path: Path, sources: tuple[str, ...] = ("rtn",)) -> Folders:
    base = tmp_path / "dados"
    folders = Folders(
        pasta=base,
        bruto=base / "bruto",
        trabalho=base / "trabalho",
        lake=base / "lake",
        ledger=base / "ledger",
        travas=base / "travas",
        estado=base / "estado",
        geracoes=base / "geracoes",
    )
    ensure_folders(folders, sources)
    return folders


def _summary(uid: str = "u1", source: str = "rtn", exit_code: int = 0) -> Summary:
    summary = Summary(
        run_uid=uid,
        fonte=source,
        host_id="a3f9c21b",
        geracao="g1",
        runner="0.1.0",
        papeis=["coletar", "converter"],
        resultado="ok",
        exit_code=exit_code,
        iniciada_em="2026-12-26T10:00:00Z",
        terminada_em="2026-12-26T10:20:34Z",
        duracao_segundos=1234.5,
    )
    with_result(summary, exit_code)
    return summary


def _ts(year: int, month: int = 6, day: int = 1) -> float:
    return datetime(year, month, day, tzinfo=UTC).timestamp()


# --- exitcodes ---------------------------------------------------------------------


def test_exit_constants() -> None:
    assert (exitcodes.OK, exitcodes.PARTIAL, exitcodes.REBUILD_PENDING) == (0, 3, 20)
    assert (exitcodes.NOT_RUN, exitcodes.CONFIG, exitcodes.TIMEOUT) == (75, 78, 124)
    assert exitcodes.SIGNAL_EXITS == (129, 130, 143)
    assert exitcodes.SUCCESS_EXIT_STATUS == (3, 20, 75)
    assert exitcodes.signal_exit(signal.SIGTERM) == 143


def test_exit_codes_are_an_int_enum_and_results_are_the_documented_words() -> None:
    assert issubclass(exitcodes.ExitCode, int)
    assert exitcodes.ExitCode(124) is exitcodes.ExitCode.TIMEOUT
    assert int(exitcodes.ExitCode.NOT_RUN) == 75
    assert exitcodes.RESULTS == (
        "ok",
        "parcial",
        "falhou",
        "timeout",
        "pulada",
        "adiada",
        "interrompida",
        "pendente_confirmacao",
    )


@pytest.mark.parametrize(
    ("code", "result"),
    [
        (0, "ok"),
        (1, "falhou"),
        (2, "falhou"),
        (3, "parcial"),
        (20, "pendente_confirmacao"),
        (75, "adiada"),
        (78, "falhou"),
        (124, "timeout"),
        (130, "interrompida"),
        (143, "interrompida"),
        (99, "falhou"),
    ],
)
def test_result_of(code: int, result: str) -> None:
    assert exitcodes.result_of(code) == result
    assert result in exitcodes.RESULTS


def test_describe() -> None:
    assert "tempo" in exitcodes.describe(124)
    assert exitcodes.describe(77) == "código 77"


# --- Summary -----------------------------------------------------------------------


def test_utc_text() -> None:
    assert utc_text(0) == "1970-01-01T00:00:00Z"
    moment = datetime(2026, 12, 26, 10, 0, 5, 999, tzinfo=UTC)
    assert utc_text(moment) == "2026-12-26T10:00:05Z"


def test_summary_keys_in_design_order() -> None:
    data = _summary().to_dict()
    assert list(data) == EXPECTED_KEYS
    assert data["versao"] == 1
    assert data["coleta"] is None
    assert data["repeticao"] == {"origem": None, "proxima": None}
    assert data["resultado"] == "ok"


def test_limit_errors_counts_and_cuts() -> None:
    kept, truncated = limit_errors(["a", "b"])
    assert kept == ["a", "b"] and not truncated
    kept, truncated = limit_errors([f"e{i}" for i in range(25)])
    assert len(kept) == 20 and truncated
    kept, truncated = limit_errors(["x" * 400])
    assert len(kept[0]) == 300 and truncated
    kept, truncated = limit_errors(["x" * 300])
    assert len(kept[0]) == 300 and not truncated


def test_collection_block() -> None:
    block = collection_block(total=12, ok=10, falhas=2, bytes=99, erros=["boom"])
    assert block == {
        "total": 12,
        "ok": 10,
        "falhas": 2,
        "bytes": 99,
        "erros": ["boom"],
        "erros_truncados": False,
    }


def test_write_summary_is_atomic_and_readable(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    summary = _summary()
    summary.coleta = collection_block(total=1, ok=1, falhas=0, bytes=5)
    path = write_summary(folders, summary)
    assert path == folders.summaries("rtn") / "u1.json"
    assert read_summary(path) == json.loads(json.dumps(summary.to_dict()))
    assert [p.name for p in path.parent.iterdir()] == ["u1.json"]


def test_write_json_atomic_keeps_old_file_on_failure(tmp_path: Path) -> None:
    path = tmp_path / "a.json"
    write_json_atomic(path, {"a": 1})
    with pytest.raises(TypeError):
        write_json_atomic(path, {"a": object()})
    assert json.loads(path.read_text()) == {"a": 1}
    assert [p.name for p in tmp_path.iterdir()] == ["a.json"]


def test_read_summary_tolerates_garbage(tmp_path: Path) -> None:
    path = tmp_path / "x.json"
    assert read_summary(path) is None
    path.write_text("{quebrado")
    assert read_summary(path) is None
    path.write_text("[1]")
    assert read_summary(path) is None


def test_with_result_overrides_default() -> None:
    summary = _summary()
    with_result(summary, 0, "pulada")
    assert (summary.exit_code, summary.resultado) == (0, "pulada")


# --- historico ---------------------------------------------------------------------


def test_history_line_is_a_subset() -> None:
    line = _summary().history_line()
    assert tuple(line) == HISTORY_FIELDS
    assert line["run_uid"] == "u1"


def test_history_appends_one_line_per_round(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    now = _ts(2026)
    record(folders, _summary("u1"), now=now)
    # A rotação compara o ano de ``now`` com o da data de modificação do arquivo.
    os.utime(folders.history, (now, now))
    record(folders, _summary("u2", exit_code=1), now=now)
    lines = folders.history.read_text().splitlines()
    assert [json.loads(x)["run_uid"] for x in lines] == ["u1", "u2"]
    assert json.loads(lines[1])["resultado"] == "falhou"


def test_history_rotates_by_year(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    append_history(folders, _summary("u1"), now=_ts(2026))
    os.utime(folders.history, (_ts(2026), _ts(2026)))
    append_history(folders, _summary("u2"), now=_ts(2027, 1, 2))
    assert [
        json.loads(x)["run_uid"] for x in folders.history.read_text().splitlines()
    ] == ["u2"]
    old = folders.history.with_name("historico-2026.jsonl")
    assert json.loads(old.read_text())["run_uid"] == "u1"


def test_history_rotates_by_size_without_clobbering(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    now = _ts(2026)
    append_history(folders, _summary("u1"), now=now, max_bytes=10)
    os.utime(folders.history, (now, now))
    append_history(folders, _summary("u2"), now=now, max_bytes=10)
    os.utime(folders.history, (now, now))
    append_history(folders, _summary("u3"), now=now, max_bytes=10)
    names = sorted(p.name for p in folders.history.parent.glob("historico*.jsonl"))
    assert names == [
        "historico-2026-2.jsonl",
        "historico-2026.jsonl",
        "historico.jsonl",
    ]
    assert json.loads(folders.history.read_text())["run_uid"] == "u3"


def test_history_does_not_rotate_below_limit_in_same_year(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    now = _ts(2026)
    for uid in ("u1", "u2"):
        append_history(folders, _summary(uid), now=now)
        os.utime(folders.history, (now, now))
    assert len(folders.history.read_text().splitlines()) == 2
    assert not list(folders.history.parent.glob("historico-*.jsonl"))


# --- logs e retenção ---------------------------------------------------------------


def test_ok_round_deletes_its_log(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    log = folders.logs("rtn") / "u1.log"
    log.write_text("tudo certo")
    summary = _summary()
    assert finish_log(folders, summary, log) is None
    assert not log.exists()
    assert summary.log is None
    assert not list(folders.failure_logs.iterdir())


def test_failed_round_moves_its_log(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    log = folders.logs("rtn") / "u1.log"
    log.write_text("deu ruim")
    summary = _summary(exit_code=1)
    target = finish_log(folders, summary, log)
    assert target == folders.failure_logs / "rtn_u1.log"
    assert target.read_text() == "deu ruim"
    assert not log.exists()
    assert summary.log == str(target)


def test_exit_zero_with_other_result_keeps_log(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    log = folders.logs("rtn") / "u1.log"
    log.write_text("pulada")
    summary = _summary()
    with_result(summary, 0, "pulada")
    assert finish_log(folders, summary, log) is not None


def test_finish_log_without_log(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    assert finish_log(folders, _summary(), None) is None
    assert (
        finish_log(folders, _summary(exit_code=1), folders.logs("rtn") / "x.log")
        is None
    )


def test_ok_round_with_missing_log_is_fine(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    assert finish_log(folders, _summary(), folders.logs("rtn") / "nao.log") is None


def test_retention_by_age(tmp_path: Path) -> None:
    folders = _folders(tmp_path, ("rtn", "ibge"))
    now = _ts(2026, 12, 26)
    day = 86400

    def make(path: Path, age_days: int) -> Path:
        path.write_text("x")
        os.utime(path, (now - age_days * day, now - age_days * day))
        return path

    old_s = make(folders.summaries("rtn") / "old.json", 91)
    new_s = make(folders.summaries("rtn") / "new.json", 89)
    old_s2 = make(folders.summaries("ibge") / "old.json", 120)
    old_l = make(folders.failure_logs / "rtn_old.log", 31)
    new_l = make(folders.failure_logs / "rtn_new.log", 29)
    other = make(folders.failure_logs / "nota.txt", 400)
    result = apply_retention(folders, ["rtn", "ibge"], now=now)
    assert result == {"resumos": 2, "logs": 1}
    assert not old_s.exists() and not old_s2.exists() and not old_l.exists()
    assert new_s.exists() and new_l.exists() and other.exists()


def test_retention_tolerates_missing_folders(tmp_path: Path) -> None:
    folders = _folders(tmp_path, ())
    assert apply_retention(folders, ["nada"], now=_ts(2026)) == {
        "resumos": 0,
        "logs": 0,
    }
