"""Classificação de falha, política de repetição, contador e linha do systemd-run."""

from __future__ import annotations

import multiprocessing
import time
from datetime import date
from pathlib import Path

import pytest

from quantilica.runner.config import FAILURE_CATEGORIES, RepeticaoConfig
from quantilica.runner.failure import (
    CounterBusy,
    FailureClass,
    RetryCounter,
    RetryPolicy,
    SystemdScheduler,
    build_systemd_run_argv,
    classify,
    flock_wait,
    origin_day,
    read_log_tail,
    repeat_unit_name,
)
from quantilica.runner.paths import Folders, ensure_folders


def _folders(tmp_path: Path) -> Folders:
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
    ensure_folders(folders)
    return folders


# --- classify ----------------------------------------------------------------------


def test_enum_matches_config_categories() -> None:
    assert tuple(k.value for k in FailureClass) == FAILURE_CATEGORIES


@pytest.mark.parametrize(
    ("exit_code", "signal", "expected"),
    [
        (124, None, FailureClass.TIMEOUT),
        (124, 9, FailureClass.TIMEOUT),
        (137, 9, FailureClass.OOM_KILLED),
        (143, 15, FailureClass.SIGNALED),
        (129, None, FailureClass.SIGNALED),
        (130, None, FailureClass.SIGNALED),
        (143, None, FailureClass.SIGNALED),
        (3, None, FailureClass.PARTIAL_SYNC),
        (75, None, FailureClass.LOCAL_INFRA),
        (78, None, FailureClass.CONFIG_ERROR),
        (1, None, FailureClass.GENERIC_FAILURE),
    ],
)
def test_classify_by_exit_and_signal(
    exit_code: int, signal: int | None, expected: FailureClass
) -> None:
    assert classify(exit_code, signal, "") is expected


def test_exit_rules_win_over_log_text() -> None:
    assert classify(75, None, "ConnectError: refused") is FailureClass.LOCAL_INFRA
    assert classify(3, None, "[erro interno] x") is FailureClass.PARTIAL_SYNC


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        ("[erro interno] falhou", FailureClass.SCRIPT_ERROR),
        ("[uso] argumento ausente", FailureClass.CONFIG_ERROR),
        ("httpx.ReadError: read timed out", FailureClass.TIMEOUT),
        ("RuntimeError: CUDA out of memory", FailureClass.OOM_KILLED),
        ("HTTP 503 Service Unavailable", FailureClass.UPSTREAM_UNAVAILABLE),
        ("status code: 502", FailureClass.UPSTREAM_UNAVAILABLE),
        (
            "httpx.ConnectError: [Errno 111] Connection refused",
            FailureClass.UPSTREAM_CONNECT,
        ),
        ("socket.gaierror: Name or service not known", FailureClass.UPSTREAM_CONNECT),
        ("ssl.SSLError: certificate verify failed", FailureClass.UPSTREAM_SSL),
        (
            "json.decoder.JSONDecodeError: Expecting value",
            FailureClass.DATA_PARSE_ERROR,
        ),
        ("OSError: [Errno 28] No space left on device", FailureClass.LOCAL_INFRA),
        (
            "PermissionError: [Errno 13] Permission denied: 'x'",
            FailureClass.LOCAL_INFRA,
        ),
        ("algo estranho", FailureClass.GENERIC_FAILURE),
    ],
)
def test_classify_by_text(line: str, expected: FailureClass) -> None:
    assert classify(1, None, f"início\n{line}\n") is expected


def test_5xx_number_without_http_context_is_not_unavailable() -> None:
    assert classify(1, None, "processou 503 linhas") is FailureClass.GENERIC_FAILURE


def test_ingest_and_alert_lines_are_ignored() -> None:
    log = "[ingest] ConnectError ao falar com o destino\n[Alerta] timed out\nfim ruim\n"
    assert classify(1, None, log) is FailureClass.GENERIC_FAILURE


def test_footer_and_trailing_blank_lines_are_ignored() -> None:
    log = "ConnectError: refused\n[resumo] timed out tudo\n[fim] ok\n\n"
    assert classify(1, None, log) is FailureClass.UPSTREAM_CONNECT


def test_most_recent_specific_cause_wins() -> None:
    log = "ConnectError: refused\nHTTP 503 Service Unavailable\n"
    assert classify(1, None, log) is FailureClass.UPSTREAM_UNAVAILABLE


def test_generic_last_line_does_not_hide_earlier_specific_cause() -> None:
    log = "httpx.ConnectError: refused\nRuntimeError: abortado\n"
    assert classify(1, None, log) is FailureClass.UPSTREAM_CONNECT


def test_only_last_traceback_chain_counts() -> None:
    old = (
        "Traceback (most recent call last):\n  File 'a.py', line 1\n"
        "ConnectError: refused\n"
    )
    new = (
        "Traceback (most recent call last):\n  File 'b.py', line 2\n"
        "json.decoder.JSONDecodeError: bad\n"
    )
    assert (
        classify(1, None, old + "outra coisa\n" + new) is FailureClass.DATA_PARSE_ERROR
    )


def test_chained_exceptions_are_one_chain() -> None:
    log = (
        "Traceback (most recent call last):\n  File 'a.py', line 1\n"
        "ConnectError: refused\n\n"
        "The above exception was the direct cause of the following exception:\n\n"
        "Traceback (most recent call last):\n  File 'b.py', line 2\n"
        "RuntimeError: falha ao baixar\n"
    )
    assert classify(1, None, log) is FailureClass.UPSTREAM_CONNECT


def test_unrelated_traceback_before_is_not_chained() -> None:
    log = (
        "Traceback (most recent call last):\n  File 'a.py', line 1\n"
        "ConnectError: refused\n\n"
        "Traceback (most recent call last):\n  File 'b.py', line 2\n"
        "RuntimeError: nada\n"
    )
    assert classify(1, None, log) is FailureClass.GENERIC_FAILURE


def test_only_last_twenty_lines_of_chain_are_examined() -> None:
    lines = ["Traceback (most recent call last):", "ConnectError: refused"]
    lines += [f"RuntimeError: passo {i}" for i in range(20)]
    assert classify(1, None, "\n".join(lines)) is FailureClass.GENERIC_FAILURE


def test_window_drops_text_before_the_last_200k_chars() -> None:
    log = "ConnectError: refused\n" + "x" * 250_000 + "\nfim\n"
    assert classify(1, None, log) is FailureClass.GENERIC_FAILURE


def test_read_log_tail(tmp_path: Path) -> None:
    path = tmp_path / "a.log"
    assert read_log_tail(path) == ""
    path.write_text("a" * 500_000 + "FIM")
    tail = read_log_tail(path)
    assert tail.endswith("FIM")
    assert len(tail) == 200_000


# --- RetryPolicy -------------------------------------------------------------------


def _policy(**kwargs: object) -> RetryPolicy:
    return RetryPolicy(RepeticaoConfig(ativa=True, **kwargs))  # type: ignore[arg-type]


def test_policy_repeats_listed_class() -> None:
    decision = _policy().decide(1, None, FailureClass.UPSTREAM_CONNECT, 0)
    assert decision.retry


def test_policy_off_never_repeats() -> None:
    policy = RetryPolicy(RepeticaoConfig(ativa=False))
    assert not policy.decide(1, None, FailureClass.UPSTREAM_CONNECT, 0).retry


def test_exit_124_never_repeats_even_with_timeout_class_listed() -> None:
    policy = _policy()
    assert FailureClass.TIMEOUT in policy.config.categorias
    assert not policy.decide(124, None, FailureClass.TIMEOUT, 0).retry


def test_timeout_class_with_other_exit_repeats() -> None:
    assert _policy().decide(1, None, FailureClass.TIMEOUT, 0).retry


@pytest.mark.parametrize("exit_code", [0, 3])
def test_policy_skips_ok_and_partial(exit_code: int) -> None:
    assert not _policy().decide(exit_code, None, FailureClass.UPSTREAM_CONNECT, 0).retry


def test_policy_skips_any_signal() -> None:
    assert not _policy().decide(143, 15, FailureClass.UPSTREAM_CONNECT, 0).retry


@pytest.mark.parametrize("exit_code", [129, 130, 143])
def test_policy_never_repeats_a_signal_exit_even_without_the_signal_number(
    exit_code: int,
) -> None:
    log = "httpx.ConnectError: connection refused\n"
    klass = classify(exit_code, None, log)
    assert klass is FailureClass.SIGNALED
    assert not _policy().decide(exit_code, None, klass, 0).retry
    # mesmo com uma classe que repetiria, a saída por sinal manda
    assert not _policy().decide(exit_code, None, FailureClass.UPSTREAM_CONNECT, 0).retry


def test_policy_never_repeats_a_pending_rebuild_confirmation() -> None:
    decision = _policy().decide(20, None, FailureClass.UPSTREAM_CONNECT, 0)
    assert not decision.retry
    assert "confirmação" in decision.reason


def test_policy_skips_class_out_of_list() -> None:
    assert not _policy().decide(1, None, FailureClass.DATA_PARSE_ERROR, 0).retry


def test_policy_skips_foreign_executable() -> None:
    decision = _policy().decide(
        1, None, FailureClass.UPSTREAM_CONNECT, 0, generation_executable=False
    )
    assert not decision.retry
    assert "geração" in decision.reason


def test_policy_ceiling() -> None:
    policy = _policy(max=2)
    assert policy.decide(1, None, FailureClass.UPSTREAM_CONNECT, 1).retry
    assert not policy.decide(1, None, FailureClass.UPSTREAM_CONNECT, 2).retry


# --- RetryCounter ------------------------------------------------------------------


def test_origin_day_inherits_or_uses_today() -> None:
    today = date(2026, 12, 26)
    assert origin_day({}, today) == "20261226"
    assert origin_day({"QUANTILICA_RUNNER_DIA_ORIGEM": "20261225"}, today) == "20261225"
    assert origin_day({"QUANTILICA_RUNNER_DIA_ORIGEM": "ontem"}, today) == "20261226"


def test_counter_reserves_up_to_ceiling(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    counter = RetryCounter(folders)
    assert counter.count("rtn", "20261226") == 0
    assert counter.reserve("rtn", "20261226", 2) == 1
    assert counter.reserve("rtn", "20261226", 2) == 2
    assert counter.reserve("rtn", "20261226", 2) is None
    assert counter.count("rtn", "20261226") == 2
    assert counter.reserve("rtn", "20261227", 2) == 1
    assert counter.reserve("outra", "20261226", 2) == 1


def test_counter_uses_dot_n_and_lock_files(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    RetryCounter(folders).reserve("rtn", "20261226", 2)
    folder = folders.travas / "repeticoes"
    assert (folder / "rtn_20261226.n").read_text().strip() == "1"
    assert (folder / "rtn_20261226.n.lock").exists()


def test_counter_release(tmp_path: Path) -> None:
    counter = RetryCounter(_folders(tmp_path))
    counter.release("rtn", "20261226")
    assert counter.count("rtn", "20261226") == 0
    counter.reserve("rtn", "20261226", 2)
    counter.release("rtn", "20261226")
    assert counter.count("rtn", "20261226") == 0


def test_counter_garbage_file_counts_zero(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    folders.retry_counter("rtn", "20261226").write_text("lixo")
    assert RetryCounter(folders).count("rtn", "20261226") == 0


def test_counter_purges_only_old_files(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    counter = RetryCounter(folders)
    for day in ("20261215", "20261219", "20261220", "20261226"):
        counter.reserve("rtn", day, 2)
    folder = folders.travas / "repeticoes"
    (folder / "estranho.txt").write_text("x")
    removed = counter.purge(date(2026, 12, 27))
    assert removed == 4  # 20261215 e 20261219: cada um com .n e .n.lock
    left = sorted(p.name for p in folder.iterdir())
    assert "rtn_20261215.n" not in left
    assert "rtn_20261219.n.lock" not in left
    assert "rtn_20261220.n" in left
    assert "estranho.txt" in left


def test_counter_purge_without_folder(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    (folders.travas / "repeticoes").rmdir()
    assert RetryCounter(folders).purge(date(2026, 12, 27)) == 0


def _hold(path: str, ready: object, release: object) -> None:
    with flock_wait(Path(path)):
        ready.set()  # type: ignore[attr-defined]
        release.wait(30)  # type: ignore[attr-defined]


def test_counter_busy_when_lock_held_by_another_process(tmp_path: Path) -> None:
    folders = _folders(tmp_path)
    lock = folders.retry_counter("rtn", "20261226").with_name("rtn_20261226.n.lock")
    ctx = multiprocessing.get_context("spawn")
    ready, release = ctx.Event(), ctx.Event()
    proc = ctx.Process(target=_hold, args=(str(lock), ready, release))
    proc.start()
    try:
        assert ready.wait(60)
        ticks = iter(range(10_000))
        counter = RetryCounter(
            folders, wait=10.0, clock=lambda: float(next(ticks)), sleep=lambda _s: None
        )
        with pytest.raises(CounterBusy):
            counter.reserve("rtn", "20261226", 2)
    finally:
        release.set()
        proc.join(60)
    assert RetryCounter(folders).reserve("rtn", "20261226", 2) == 1


def test_flock_wait_is_reentrant_across_sequential_uses(tmp_path: Path) -> None:
    path = tmp_path / "x" / "a.lock"
    with flock_wait(path):
        pass
    start = time.monotonic()
    with flock_wait(path):
        pass
    assert time.monotonic() - start < 30


# --- SystemdScheduler --------------------------------------------------------------


def test_unit_name() -> None:
    assert (
        repeat_unit_name("rtn", "20261226", 2) == "quantilica-repeticao-rtn-20261226-2"
    )


def test_systemd_run_line() -> None:
    line = build_systemd_run_argv(
        "3h",
        "quantilica-repeticao-rtn-20261226-1",
        {"QUANTILICA_RUNNER_CONFIG": "/x/runner.toml", "LANG": "C.UTF-8"},
        ["/g/atual/venv/bin/quantilica", "runner", "run", "rtn"],
        {
            "MemoryMax": "1200000000",
            "SuccessExitStatus": "3 20 75",
            "KillMode": "control-group",
        },
    )
    assert line == [
        "systemd-run",
        "--user",
        "--quiet",
        "--collect",
        "--on-active=3h",
        "--unit=quantilica-repeticao-rtn-20261226-1",
        "--setenv=QUANTILICA_RUNNER_CONFIG=/x/runner.toml",
        "--setenv=LANG=C.UTF-8",
        "-p",
        "MemoryMax=1200000000",
        "-p",
        "SuccessExitStatus=3 20 75",
        "-p",
        "KillMode=control-group",
        "--",
        "/g/atual/venv/bin/quantilica",
        "runner",
        "run",
        "rtn",
    ]


def test_systemd_run_line_needs_a_command() -> None:
    with pytest.raises(ValueError):
        build_systemd_run_argv("3h", "u", {}, [], {})


def test_guard_blocks_systemd_scheduler() -> None:
    with pytest.raises(AssertionError, match="SystemdScheduler"):
        SystemdScheduler()
