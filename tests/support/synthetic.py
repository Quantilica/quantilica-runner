"""Históricos sintéticos: aleatórios e pequenos (prova contra o core) e o de volume.

``random_history`` gera um histórico com os casos que a escolha da vigente trata
(caminhos com acento e maiúscula, datas com e sem fração, reobservações, exclusões
comuns, ``use_previous`` e por caminho, caminho em duas fontes, fonte de seleção
própria). ``write_history`` grava num ledger e ``reference_versions`` monta os
mesmos dados como objetos do core, sem passar pelo SQL. ``build_volume`` cria por SQL
direto o ledger de volume da seção de custo (342.080 versões em 30 fontes).
"""

from __future__ import annotations

import hashlib
import random
import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from quantilica.core.ledger import LedgerVersion

from quantilica.runner.ledger import clock, db

SOURCES = ("alfa", "beta", "antt", "comex", "comexstat", "zeta")
_NAMES = ("dados", "Série", "relatório", "ÍNDICE", "tabela", "Base_2020")
_FOLDERS = ("a", "B", "ção", "Z")
BASE = datetime(2025, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class VersionSpec:
    path: str
    source: str
    sha: str
    observed_at: datetime
    dataset: str
    url: str
    size: int
    verified: bool
    reobserved_seq: int | None


@dataclass
class History:
    versions: list[VersionSpec] = field(default_factory=list)
    sha_exclusions: list[tuple[str, bool]] = field(default_factory=list)
    path_exclusions: list[tuple[str, str]] = field(default_factory=list)


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def random_history(seed: int) -> History:
    rng = random.Random(seed)
    history = History()
    contents = [sha(f"{seed}-{i}") for i in range(rng.randint(4, 14))]
    paths = [
        f"{rng.choice(_FOLDERS)}/{rng.choice(_NAMES)}_{rng.choice(('', '2021', '2022-03'))}"
        f"{rng.randint(0, 3)}.csv"
        for _ in range(rng.randint(3, 12))
    ]
    reobserved = 0
    for _ in range(rng.randint(8, 60)):
        moment = BASE + timedelta(
            days=rng.randint(0, 40),
            seconds=rng.randint(0, 86399),
            microseconds=rng.choice((0, 0, 500000, rng.randint(1, 999999))),
        )
        source = rng.choice(SOURCES)
        seq = None
        if rng.random() < 0.15:
            reobserved += 1
            seq = reobserved
        history.versions.append(
            VersionSpec(
                path=rng.choice(paths),
                source=source,
                sha=rng.choice(contents),
                observed_at=moment,
                dataset=rng.choice(("", "d1", "d2")),
                url=rng.choice(("", "https://exemplo.test/x")),
                size=rng.randint(0, 5000),
                verified=rng.random() < 0.8,
                reobserved_seq=seq,
            )
        )
    for content in rng.sample(contents, k=rng.randint(0, 3)):
        history.sha_exclusions.append((content, rng.random() < 0.5))
    for _ in range(rng.randint(0, 3)):
        history.path_exclusions.append((rng.choice(paths), rng.choice(contents)))
    return history


def write_history(conn: sqlite3.Connection, history: History) -> list[int]:
    """Grava o histórico (dentro de uma transação aberta) e devolve os ids."""
    sizes: dict[str, int] = {}
    for v in history.versions:
        sizes.setdefault(v.sha, v.size)
    for content, size in sizes.items():
        conn.execute(
            "INSERT OR IGNORE INTO artifact (sha256, size_bytes, first_seen_at,"
            " last_seen_at) VALUES (?, ?, ?, ?)",
            (content, size, clock.to_db(BASE), clock.to_db(BASE)),
        )
    ids = []
    seen: set[tuple[str, str]] = set()
    for n, v in enumerate(history.versions):
        verified = v.verified and (v.path, v.sha) not in seen
        if verified:
            seen.add((v.path, v.sha))
        cursor = conn.execute(
            "INSERT INTO file_version (event_id, observed_at, sha256, source_id,"
            " dataset_id, original_path, url, verified, reobserved_seq, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                f"00000000-0000-4000-8000-{n:012d}",
                clock.to_db(v.observed_at),
                v.sha,
                v.source,
                v.dataset,
                v.path,
                v.url,
                int(verified),
                v.reobserved_seq,
                clock.to_db(BASE),
            ),
        )
        assert cursor.lastrowid is not None
        ids.append(cursor.lastrowid)
    for content, use_previous in history.sha_exclusions:
        conn.execute(
            "INSERT INTO file_exclusion (sha256, reason, use_previous, created_at)"
            " VALUES (?, 'motivo', ?, ?)",
            (content, int(use_previous), clock.to_db(BASE)),
        )
    for path, content in history.path_exclusions:
        conn.execute(
            "INSERT OR IGNORE INTO file_exclusion_path (original_path, sha256,"
            " reason, created_at) VALUES (?, ?, 'motivo', ?)",
            (path, content, clock.to_db(BASE)),
        )
    return ids


def reference_versions(history: History, ids: list[int]) -> list[LedgerVersion]:
    """Os mesmos dados como o core os recebe, sem passar pelo ledger."""
    return [
        LedgerVersion(
            original_path=v.path,
            sha256=v.sha,
            source_id=v.source,
            url=v.url,
            size_bytes=next(x.size for x in history.versions if x.sha == v.sha),
            observed_at=v.observed_at,
            created_at=BASE,
            id=vid,
            payload={"dataset_id": v.dataset},
        )
        for v, vid in zip(history.versions, ids, strict=True)
    ]


def wipe(conn: sqlite3.Connection) -> None:
    """Esvazia as tabelas de dados e de cache (a numeração recomeça)."""
    for table in (
        "plan_current",
        "plan_cache",
        "file_exclusion_path",
        "file_exclusion",
        "file_version",
        "artifact",
    ):
        conn.execute(f"DELETE FROM {table}")  # noqa: S608
    conn.execute("DELETE FROM sqlite_sequence")


# --------------------------------------------------------------------------------------
# Volume
# --------------------------------------------------------------------------------------

#: Versões por fonte (30 fontes, 342.080 no total; a maior tem 120.000).
VOLUME_SIZES = (
    120000, 55000, 40000, 36490, 22000, 16000, 12000, 9000, 7000, 5500,
    4200, 3300, 2600, 2000, 1500, 1200, 900, 700, 550, 450,
    350, 280, 220, 180, 150, 130, 110, 100, 90, 80,
)  # fmt: skip
VOLUME_TOTAL = sum(VOLUME_SIZES)
assert VOLUME_TOTAL == 342_080


def volume_source(index: int) -> str:
    return f"fonte{index:02d}"


def build_volume(path: str, *, seed: int = 20260101) -> dict[str, int]:
    """Cria o ledger de volume em ``path`` e devolve as contagens por fonte.

    1 a 6 versões por caminho, 3% sem verificação, 50 exclusões (10 com
    ``use_previous``). Gravação direta por SQL, em lotes.
    """
    db.open_ledger(path)
    conn = db.connect(path)
    rng = random.Random(seed)
    stamp = clock.to_db(BASE)
    counts: dict[str, int] = {}
    shas: list[str] = []
    try:
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("BEGIN IMMEDIATE")
        serial = 0
        for index, total in enumerate(VOLUME_SIZES):
            source = volume_source(index)
            counts[source] = total
            artifacts: list[tuple[str, int, str, str]] = []
            versions: list[tuple[object, ...]] = []
            made = 0
            group = 0
            while made < total:
                per_path = min(rng.randint(1, 6), total - made)
                original = f"{source}/{2000 + group % 25}/arquivo_{group:06d}.csv"
                moment = BASE + timedelta(seconds=rng.randint(0, 3_000_000))
                for _ in range(per_path):
                    serial += 1
                    content = hashlib.sha256(f"v{seed}-{serial}".encode()).hexdigest()
                    if len(shas) < 5000:
                        shas.append(content)
                    moment += timedelta(
                        seconds=rng.randint(1, 100_000),
                        microseconds=rng.choice((0, 250000, 999999)),
                    )
                    artifacts.append((content, rng.randint(1, 10**6), stamp, stamp))
                    versions.append(
                        (
                            f"00000000-0000-4000-8000-{serial:012d}",
                            clock.to_db(moment),
                            content,
                            source,
                            f"d{group % 7}",
                            original,
                            int(rng.random() > 0.03),
                            stamp,
                        )
                    )
                made += per_path
                group += 1
            conn.executemany(
                "INSERT INTO artifact (sha256, size_bytes, first_seen_at,"
                " last_seen_at) VALUES (?, ?, ?, ?)",
                artifacts,
            )
            conn.executemany(
                "INSERT INTO file_version (event_id, observed_at, sha256, source_id,"
                " dataset_id, original_path, verified, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                versions,
            )
        for n, content in enumerate(rng.sample(shas, 50)):
            conn.execute(
                "INSERT INTO file_exclusion (sha256, reason, use_previous, created_at)"
                " VALUES (?, 'volume', ?, ?)",
                (content, int(n < 10), stamp),
            )
        conn.execute("COMMIT")
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    return counts
