"""Carregador de retrato: grava o histórico capturado de um ledger no SQLite embutido.

Um retrato é uma pasta tirada só com ``GET`` do ledger de referência (o formato cru
da captura, o mesmo que ``make_golden.py`` grava a partir do portal efêmero)::

    <pasta>/
      exclusoes-p1.json, exclusoes-p2.json ...   GET exclusions (com ``data`` e ``meta``)
      excecoes.json                              GET exceptions?include_expired=true
      pares/<a>,<b>/plano.json, vigentes-p1.json (opcional: GET plan e current?sources=)
      <fonte>/
        plano-antes.json, plano-depois.json      GET sources/{id}/plan, antes e depois
        paginas-paths.jsonl                      GET sources/{id}/paths, uma página por linha
        vigentes-p1.json ...                     GET sources/{id}/current (páginas)
        excluidas-p1.json ...                    GET sources/{id}/current?view=excluded

As versões entram mantendo o ``id`` do ledger de referência (o desempate da escolha
da vigente usa o ``id``). ``event_id`` é um ``uuid5`` de fonte e ``id``; ``created_at``
é o ``observed_at``; a ``url`` só existe onde as listas de vigentes e excluídas a
trazem; o tamanho vem dessas listas e, nas demais versões, do próprio histórico.

O carregador recusa o retrato que não é atômico: sem nenhuma fonte, sem algum arquivo
de uma fonte, com assinatura de antes diferente da de depois, ou com as listas
incompatíveis com o plano.
"""

from __future__ import annotations

import json
import re
import sqlite3
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from quantilica.runner.ledger import clock, db

NAMESPACE = uuid.UUID("5d0f3b1e-6a54-4d8e-9f6b-0b3a5c2f7e11")
_PAGE = re.compile(r"-p(\d+)\.json$")


class RetratoInvalido(ValueError):
    """O retrato não pode ser carregado (incompleto, não atômico ou incoerente)."""


@dataclass
class Gabarito:
    """O que o ledger de referência respondeu, por fonte, para comparar."""

    plan: dict[str, Any]
    current: list[dict[str, Any]]
    excluded: list[dict[str, Any]]


@dataclass
class Retrato:
    folder: Path
    sources: dict[str, Gabarito] = field(default_factory=dict)
    exclusions: list[dict[str, Any]] = field(default_factory=list)
    exceptions: dict[str, Any] = field(default_factory=dict)
    pairs: dict[tuple[str, ...], tuple[dict[str, Any], list[dict[str, Any]]]] = field(
        default_factory=dict
    )
    versions: int = 0


def _json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise RetratoInvalido(
            f"falta o arquivo {path.name} em {path.parent.name}"
        ) from None
    except json.JSONDecodeError as exc:
        raise RetratoInvalido(f"{path.name} não é JSON: {exc}") from exc


def _pages(folder: Path, prefix: str) -> list[Path]:
    found = [
        (int(m.group(1)), p)
        for p in folder.glob(f"{prefix}-p*.json")
        if (m := _PAGE.search(p.name))
    ]
    if not found:
        raise RetratoInvalido(f"falta {prefix}-p1.json em {folder.name}")
    ordered = sorted(found)
    if [n for n, _ in ordered] != list(range(1, len(ordered) + 1)):
        raise RetratoInvalido(f"páginas de {prefix} em {folder.name} não são 1..n")
    return [p for _, p in ordered]


def _listing(folder: Path, prefix: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Primeira página (cabeçalho) e todas as linhas de ``data`` de uma listagem."""
    rows: list[dict[str, Any]] = []
    head: dict[str, Any] | None = None
    signature = None
    for page in _pages(folder, prefix):
        body = _json(page)
        head = head or body
        if signature is not None and body.get("signature") != signature:
            raise RetratoInvalido(f"assinaturas diferentes entre páginas de {prefix}")
        signature = body.get("signature")
        rows.extend(body["data"])
    assert head is not None
    if len(rows) != head["meta"]["total"]:
        raise RetratoInvalido(f"{prefix} em {folder.name}: linhas e total divergem")
    return head, rows


def _stable(plan: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in plan.items() if k != "generated_at"}


def _paths(path: Path) -> Iterator[dict[str, Any]]:
    """Versões achatadas de ``paginas-paths.jsonl`` (um caminho por item)."""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        raise RetratoInvalido(
            f"falta paginas-paths.jsonl em {path.parent.name}"
        ) from None
    for line in text.splitlines():
        if not line.strip():
            continue
        for group in json.loads(line)["items"]:
            for version in group["versions"]:
                yield {
                    "original_path": group["original_path"],
                    "dataset_id": version.get("dataset_id", group["dataset_id"]),
                    **version,
                }


def _moment(text: str) -> str:
    return clock.to_db(datetime.fromisoformat(text))


def read(folder: str | Path) -> Retrato:
    """Lê e confere o retrato (sem gravar nada)."""
    root = Path(folder)
    if not root.is_dir():
        raise RetratoInvalido(f"{root.name} não é uma pasta")
    retrato = Retrato(root)
    for source_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        if source_dir.name == "pares":
            continue
        if not (source_dir / "plano-antes.json").exists():
            raise RetratoInvalido(f"{source_dir.name}: sem plano-antes.json")
        before = _stable(_json(source_dir / "plano-antes.json"))
        after = _stable(_json(source_dir / "plano-depois.json"))
        if before != after:
            raise RetratoInvalido(
                f"{source_dir.name}: o plano mudou durante a captura (refazer)"
            )
        head, current = _listing(source_dir, "vigentes")
        _, excluded = _listing(source_dir, "excluidas")
        if head["signature"] != before["signature"] or len(current) != before["count"]:
            raise RetratoInvalido(f"{source_dir.name}: vigentes diferem do plano")
        retrato.sources[source_dir.name] = Gabarito(before, current, excluded)
    if not retrato.sources:
        raise RetratoInvalido("retrato sem nenhuma fonte")
    retrato.exceptions = _json(root / "excecoes.json")
    for page in _pages(root, "exclusoes"):
        retrato.exclusions.extend(_json(page)["data"])
    for pair_dir in (
        sorted((root / "pares").glob("*")) if (root / "pares").is_dir() else []
    ):
        names = tuple(pair_dir.name.split(","))
        _, rows = _listing(pair_dir, "vigentes")
        retrato.pairs[names] = (_stable(_json(pair_dir / "plano.json")), rows)
    return retrato


def load(folder: str | Path, db_path: str) -> Retrato:
    """Cria o ledger em ``db_path`` (vazio) e grava o histórico do retrato."""
    retrato = read(folder)
    db.open_ledger(db_path)
    conn = db.connect(db_path)
    try:
        with db.write(conn):
            for source in retrato.sources:
                retrato.versions += _load_source(conn, retrato, source)
            _load_policy(conn, retrato)
    finally:
        conn.close()
    return retrato


def _load_source(conn: sqlite3.Connection, retrato: Retrato, source: str) -> int:
    folder = retrato.folder / source
    gabarito = retrato.sources[source]
    urls: dict[int, str] = {}
    sizes: dict[str, int] = {}
    for row in [*gabarito.current, *gabarito.excluded]:
        urls[row["version_id"]] = row["url"] or ""
        if row["size_bytes"] is not None:
            sizes[row["sha256"]] = row["size_bytes"]
    versions = sorted(_paths(folder / "paginas-paths.jsonl"), key=lambda v: v["id"])
    for version in versions:
        if version["size_bytes"] is not None:
            sizes.setdefault(version["sha256"], version["size_bytes"])
    first: dict[str, str] = {}
    last: dict[str, str] = {}
    for version in versions:
        moment = _moment(version["observed_at"])
        first[version["sha256"]] = min(moment, first.get(version["sha256"], moment))
        last[version["sha256"]] = max(moment, last.get(version["sha256"], moment))
    for digest in first:
        conn.execute(
            "INSERT INTO artifact (sha256, size_bytes, first_seen_at, last_seen_at)"
            " VALUES (?, ?, ?, ?) ON CONFLICT (sha256) DO UPDATE SET"
            " first_seen_at = min(first_seen_at, excluded.first_seen_at),"
            " last_seen_at = max(last_seen_at, excluded.last_seen_at)",
            (digest, sizes.get(digest) or 0, first[digest], last[digest]),
        )
    for version in versions:
        moment = _moment(version["observed_at"])
        verified = bool(version["verified"])
        conn.execute(
            "INSERT INTO file_version (id, event_id, observed_at, sha256, source_id,"
            " dataset_id, original_path, url, size_bytes, verified, outcome,"
            " gdrive_path, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                version["id"],
                str(uuid.uuid5(NAMESPACE, f"{source}:{version['id']}")),
                moment,
                version["sha256"],
                source,
                version["dataset_id"] or "",
                version["original_path"],
                urls.get(version["id"], ""),
                version["size_bytes"],
                int(verified),
                version["outcome"],
                (version["gdrive_path"] or None) if verified else None,
                moment,
            ),
        )
    return len(versions)


def _load_policy(conn: sqlite3.Connection, retrato: Retrato) -> None:
    for row in retrato.exclusions:
        stamp = _moment(row["created_at"])
        if row["kind"] == "sha":
            conn.execute(
                "INSERT OR IGNORE INTO file_exclusion (sha256, reason, note,"
                " use_previous, created_at) VALUES (?, ?, ?, ?, ?)",
                (
                    row["sha256"],
                    row["reason"],
                    row["note"],
                    int(row["use_previous"]),
                    stamp,
                ),
            )
        else:
            conn.execute(
                "INSERT OR IGNORE INTO file_exclusion_path (original_path, sha256,"
                " reason, note, created_at) VALUES (?, ?, ?, ?, ?)",
                (
                    row["original_path"],
                    row["sha256"],
                    row["reason"],
                    row["note"],
                    stamp,
                ),
            )
    shas = conn.execute("SELECT count(*) FROM file_exclusion").fetchone()[0]
    paths = conn.execute("SELECT count(*) FROM file_exclusion_path").fetchone()[0]
    if shas + paths != len(retrato.exclusions):
        raise RetratoInvalido("exclusões repetidas ou de espécie desconhecida")
    for row in retrato.exceptions["data"]:
        conn.execute(
            "INSERT INTO lake_exception (path, source_id, motivo, criado_por,"
            " criado_em, expira_em) VALUES (?, ?, ?, ?, ?, ?)",
            (
                row["path"],
                row["source_id"],
                row["motivo"],
                row["criado_por"],
                _moment(row["criado_em"]),
                _moment(row["expira_em"]) if row["expira_em"] else None,
            ),
        )
