"""Custo da vigente com volume sintético (só com ``-m slow``).

Ledger de 342.080 versões em 30 fontes (``support.synthetic``), gerado uma vez por
sessão e copiado por teste. Os limiares valem para o tempo de CPU do processo; os valores medidos ficam
na mensagem do commit que os ajustou. Sem HTTP: tudo por ``plan.resolve``.
"""

from __future__ import annotations

import multiprocessing
import shutil
import sqlite3
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from support import plan_workers, synthetic

from quantilica.runner.ledger import db, plan

pytestmark = pytest.mark.slow

BIGGEST = synthetic.volume_source(0)


@pytest.fixture(scope="session")
def volume_template(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Path:
    if "slow" not in (request.config.getoption("markexpr") or ""):
        pytest.skip("volume sintético: rode com -m slow")
    path = tmp_path_factory.mktemp("volume") / "ledger.db"
    counts = synthetic.build_volume(str(path))
    assert sum(counts.values()) == synthetic.VOLUME_TOTAL
    return path


@pytest.fixture
def volume_db(volume_template: Path, tmp_path: Path) -> str:
    target = tmp_path / "ledger.db"
    shutil.copy(volume_template, target)
    return str(target)


@pytest.fixture
def vconn(volume_db: str) -> Iterator[sqlite3.Connection]:
    connection = db.connect(volume_db)
    yield connection
    connection.close()


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    calls: list[int] = []
    original = plan.select_current

    def counting(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(plan, "select_current", counting)
    return calls


def timed(fn: Any) -> tuple[Any, float]:
    """Resultado e tempo de CPU do processo (não o de relógio): o limiar mede o custo
    da consulta e não depende da carga de outros processos na máquina."""
    started = time.process_time()
    result = fn()
    return result, time.process_time() - started


def test_the_volume_has_the_expected_shape(vconn: sqlite3.Connection) -> None:
    assert vconn.execute("SELECT count(*) FROM file_version").fetchone()[0] == 342_080
    assert (
        vconn.execute("SELECT count(DISTINCT source_id) FROM file_version").fetchone()[
            0
        ]
        == 30
    )
    assert vconn.execute("SELECT count(*) FROM file_exclusion").fetchone()[0] == 50
    big = vconn.execute(
        "SELECT count(*) FROM file_version WHERE source_id = ?", (BIGGEST,)
    ).fetchone()[0]
    assert big == 120_000
    unverified = vconn.execute("SELECT avg(verified = 0) FROM file_version").fetchone()[
        0
    ]
    assert 0.02 < unverified < 0.04


def test_token_of_the_biggest_source_is_cheap(vconn: sqlite3.Connection) -> None:
    plan._token(vconn, [BIGGEST])  # abre o arquivo e esquenta o cache de páginas
    samples = [timed(lambda: plan._token(vconn, [BIGGEST]))[1] for _ in range(5)]
    assert min(samples) < 0.100, samples
    everything = [timed(lambda: plan._token(vconn, None))[1] for _ in range(3)]
    assert min(everything) < 0.250, everything


def test_current_cold_then_hot_pages(vconn: sqlite3.Connection, spy: list[int]) -> None:
    (cold, first), took = timed(
        lambda: (lambda r: (r, r.page(limit=5000)))(
            plan.resolve(vconn, [BIGGEST], across=False)
        )
    )
    assert cold.cached is False and len(spy) == 1
    assert took < 6.0, took
    assert len(first.items) == 5000 and first.next_after is not None
    stored = vconn.execute("SELECT count(*) FROM plan_current").fetchone()[0]
    assert stored > 30_000

    def hot() -> Any:
        resolved = plan.resolve(vconn, [BIGGEST], across=False)
        one = resolved.page(limit=5000)
        two = resolved.page(after=one.next_after, limit=5000)
        return resolved, one, two

    (resolved, one, two), took = timed(hot)
    assert resolved.cached is True and len(spy) == 1
    assert took < 0.250 * 2, took  # duas páginas
    assert one.items == first.items
    assert two.items[0].path > one.items[-1].path


def test_conditional_read_answers_without_computing(
    vconn: sqlite3.Connection, spy: list[int]
) -> None:
    resolved = plan.resolve(vconn, [BIGGEST], across=False)
    assert len(spy) == 1
    known, took = timed(lambda: plan.known_signature(vconn, BIGGEST))
    assert known == resolved.signature
    assert took < 0.100, took
    assert len(spy) == 1


def test_plan_of_all_thirty_sources_cold_then_hot(
    vconn: sqlite3.Connection, spy: list[int]
) -> None:
    names = [synthetic.volume_source(i) for i in range(30)]
    cold, took = timed(lambda: plan.resolve(vconn, names, across=True))
    assert cold.cached is False and took < 12.0, took
    assert list(cold.plans) == names
    hot, took = timed(lambda: plan.resolve(vconn, names, across=True))
    assert hot.cached is True and took < 0.250, took
    assert hot.signature == cold.signature and len(spy) == 1
    everything, took = timed(lambda: plan.resolve(vconn, None, across=True))
    assert everything.cached is False and took < 12.0, took
    again, took = timed(lambda: plan.resolve(vconn, None, across=True))
    assert again.cached is True and took < 0.250, took


def test_second_process_does_not_recompute(volume_db: str) -> None:
    context = multiprocessing.get_context("spawn")
    with context.Pool(1) as pool:
        first = pool.apply(plan_workers.resolve_counting, (volume_db, BIGGEST))
    with context.Pool(1) as pool:
        second = pool.apply(plan_workers.resolve_counting, (volume_db, BIGGEST))
    assert first["calls"] == 1 and first["cached"] is False
    assert second["calls"] == 0 and second["cached"] is True
    assert second["signature"] == first["signature"]
    assert second["elapsed"] < 0.250, second


def test_peak_memory_when_rebuilding_the_biggest_source(volume_db: str) -> None:
    context = multiprocessing.get_context("spawn")
    with context.Pool(1) as pool:
        result = pool.apply(plan_workers.resolve_counting, (volume_db, BIGGEST))
    peak_mib = result["peak_kib"] / 1024
    assert peak_mib < 700, peak_mib
