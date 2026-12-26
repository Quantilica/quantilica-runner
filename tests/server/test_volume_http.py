"""Limiares HTTP do custo da vigente com volume sintético (só com ``-m slow``).

Mesmo ledger de 342.080 versões em 30 fontes do ``test_volume.py``, agora pelas
rotas, com o cliente HTTP sobre o transporte em processo (o caminho que o cliente de
coleta usa): serialização, cabeçalhos, ETag e paginação entram na conta. Os valores
medidos ficam na mensagem do commit que os ajustou.
"""

from __future__ import annotations

import json
import multiprocessing
import shutil
import statistics
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx2
import pytest
from support import synthetic, volume_workers

from quantilica.runner.ledger import backup, open_embedded_client, plan

pytestmark = pytest.mark.slow

API = "/api/v2/admin/ingest"
BIGGEST = synthetic.volume_source(0)
SOURCES = [synthetic.volume_source(i) for i in range(30)]


@pytest.fixture(scope="session")
def volume_template(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Path:
    if "slow" not in (request.config.getoption("markexpr") or ""):
        pytest.skip("volume sintético: rode com -m slow")
    path = tmp_path_factory.mktemp("volume-http") / "ledger.db"
    synthetic.build_volume(str(path))
    return path


@pytest.fixture
def volume_db(volume_template: Path, tmp_path: Path) -> str:
    target = tmp_path / "ledger.db"
    shutil.copy(volume_template, target)
    return str(target)


class Http:
    """Cliente HTTP sobre o servidor embutido do ledger de volume."""

    def __init__(self, db_path: str, key_file: Path) -> None:
        self.embedded = open_embedded_client(db_path, key_file, collect=SOURCES)
        self.key = self.embedded.config.api_key
        self.client = httpx2.Client(
            base_url="http://ledger.invalid",
            transport=self.embedded.transport,
            headers={"Authorization": f"Bearer {self.key}"},
            timeout=120.0,
        )

    def get(self, route: str, **headers: str) -> httpx2.Response:
        return self.client.get(f"{API}{route}", headers=headers)

    def post(self, route: str, body: Any) -> httpx2.Response:
        return self.client.post(
            f"{API}{route}", content=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )  # fmt: skip

    def timed(self, route: str, **headers: str) -> tuple[httpx2.Response, float]:
        """Resposta e tempo de CPU do processo (o servidor roda nele): o limiar mede o
        custo da consulta e não depende da carga de outros processos."""
        started = time.process_time()
        resp = self.get(route, **headers)
        return resp, time.process_time() - started


@pytest.fixture
def http(volume_db: str, tmp_path: Path) -> Iterator[Http]:
    handle = Http(volume_db, tmp_path / "chave")
    yield handle
    handle.client.close()


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    calls: list[int] = []
    original = plan.select_current

    def counting(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(plan, "select_current", counting)
    return calls


def test_current_of_the_biggest_source_cold_then_hot_pages(
    http: Http, spy: list[int]
) -> None:
    cold, took = http.timed(f"/sources/{BIGGEST}/current?limit=5000")
    assert cold.status_code == 200 and len(spy) == 1
    assert took < 6.0, took
    print(f"\nvigentes da maior fonte, frio: {took:.2f} s")
    first = cold.json()
    assert len(first["data"]) == 5000 and first["meta"]["next_after"] is not None
    signature = first["signature"]

    hot_one, took_one = http.timed(f"/sources/{BIGGEST}/current?limit=5000")
    after = first["meta"]["next_after"]
    route = f"/sources/{BIGGEST}/current?limit=5000&signature={signature}&after="
    hot_two, took_two = http.timed(route + after)
    assert hot_one.json()["data"] == first["data"] and len(spy) == 1
    assert hot_two.status_code == 200 and hot_two.json()["data"][0]["path"] > after
    print(f"quente: página 1 {took_one:.3f} s, página 2 {took_two:.3f} s")
    assert took_one < 0.250 and took_two < 0.250, (took_one, took_two)


def test_if_none_match_answers_304_without_computing(
    http: Http, spy: list[int]
) -> None:
    first = http.get(f"/sources/{BIGGEST}/current?limit=5000")
    etag = first.headers["ETag"]
    assert len(spy) == 1
    resp, took = http.timed(
        f"/sources/{BIGGEST}/current?limit=5000", **{"If-None-Match": etag}
    )
    print(f"\nIf-None-Match igual: 304 em {took:.4f} s")
    assert resp.status_code == 304 and took < 0.100, took
    assert len(spy) == 1


def test_plan_of_all_thirty_sources_cold_then_hot(http: Http, spy: list[int]) -> None:
    joined = ",".join(SOURCES)
    cold, took = http.timed(f"/plan?sources={joined}")
    assert cold.status_code == 200 and took < 12.0, took
    assert list(cold.json()["sources"]) == SOURCES and len(spy) == 1
    print(f"\nplano das 30 fontes, frio: {took:.2f} s")
    hot, took = http.timed(f"/plan?sources={joined}")
    print(f"plano das 30 fontes, quente: {took:.3f} s")
    assert hot.json()["sources"] == cold.json()["sources"] and took < 0.250, took
    assert len(spy) == 1


def _items(count: int, round_: int) -> list[dict[str, Any]]:
    out = []
    for n in range(count):
        path = f"{BIGGEST}/http/{round_:03d}-{n:04d}-{uuid.uuid4().hex[:6]}.csv"
        out.append(
            {
                "event_id": str(uuid.uuid4()),
                "observed_at": "2026-06-01T00:00:00Z",
                "source_id": BIGGEST,
                "original_path": path,
                "sha256": synthetic.sha(f"http-{round_}-{n}-{path}"),
                "size_bytes": 10,
                "verified": True,
                "gdrive_path": path,
            }
        )
    return out


def test_batch_of_200_on_the_biggest_source_with_a_hot_cache(
    http: Http, spy: list[int]
) -> None:
    before = http.get(f"/sources/{BIGGEST}/current?limit=1").json()
    assert len(spy) == 1
    times = []
    for round_ in range(50):
        started = time.perf_counter()
        resp = http.post("/batch", {"items": _items(200, round_)})
        times.append(time.perf_counter() - started)
        assert resp.status_code == 200, resp.text
        assert resp.json()["counts"]["inserted"] == 200
    assert max(times) < 1.5, times  # com 50 repetições o máximo cobre o p99
    print(
        f"\nlote de 200: mediana {statistics.median(times):.3f} s, máximo {max(times):.3f} s"
    )
    # a leitura seguinte reconstrói e devolve assinatura nova
    again, took = http.timed(f"/sources/{BIGGEST}/current?limit=1")
    assert len(spy) == 2
    assert again.json()["signature"] != before["signature"]
    assert again.json()["meta"]["total"] == before["meta"]["total"] + 50 * 200
    print(f"reconstrução depois de 10.000 itens novos: {took:.2f} s")


def test_a_second_process_does_not_recompute(volume_db: str, tmp_path: Path) -> None:
    emb = open_embedded_client(volume_db, tmp_path / "chave", collect=SOURCES)
    key = emb.config.api_key
    context = multiprocessing.get_context("spawn")
    with context.Pool(1) as pool:
        first = pool.apply(volume_workers.read_current, (volume_db, key, BIGGEST))
    with context.Pool(1) as pool:
        second = pool.apply(volume_workers.read_current, (volume_db, key, BIGGEST))
    assert first["status"] == second["status"] == 200
    assert first["calls"] == 1 and second["calls"] == 0
    assert second["signature"] == first["signature"] and second["rows"] == 5000
    assert second["elapsed"] < 0.5, second
    print(
        f"\nsegundo processo: {second['elapsed']:.3f} s; pico {first['peak_kib'] / 1024:.0f} MiB"
    )
    assert first["peak_kib"] / 1024 < 700, first


def test_backup_of_the_volume_ledger_idle(volume_db: str, tmp_path: Path) -> None:
    started = time.perf_counter()
    target = backup.backup(volume_db, tmp_path / "copias")
    took = time.perf_counter() - started
    size = target.stat().st_size / 2**20
    wal = Path(volume_db + "-wal")
    print(
        f"\ncópia sem gravação: {size:.0f} MiB em {took:.2f} s; WAL {wal.stat().st_size if wal.exists() else 0} B"
    )
    assert took < 60.0 and size > 50


def test_backup_of_the_volume_ledger_under_writing(
    volume_db: str, tmp_path: Path
) -> None:
    """Lotes de 200 sem parar durante a cópia: o instantâneo cai entre dois lotes."""
    import sqlite3
    import threading

    writer = Http(volume_db, tmp_path / "chave")
    stop = threading.Event()
    sent: list[int] = []
    errors: list[str] = []

    def keep_writing() -> None:
        round_ = 0
        while not stop.is_set():
            resp = writer.post("/batch", {"items": _items(200, round_)})
            if resp.status_code != 200:
                errors.append(resp.text[:200])
                return
            sent.append(round_)
            round_ += 1

    thread = threading.Thread(target=keep_writing)
    thread.start()
    try:
        while len(sent) < 3:
            time.sleep(0.01)
        started = time.perf_counter()
        target = backup.backup(volume_db, tmp_path / "copias")
        took = time.perf_counter() - started
    finally:
        stop.set()
        thread.join(60)
        writer.client.close()
    assert errors == []
    conn = sqlite3.connect(target)
    try:
        versions = conn.execute("SELECT count(*) FROM file_version").fetchone()[0]
        assert conn.execute("PRAGMA quick_check").fetchall() == [("ok",)]
    finally:
        conn.close()
    extra = versions - synthetic.VOLUME_TOTAL
    print(f"\ncópia sob gravação: {took:.2f} s com {len(sent)} lotes enviados")
    assert extra > 0 and extra % 200 == 0 and extra <= 200 * len(sent)
    assert took < 60.0
