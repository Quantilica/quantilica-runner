"""Vigente igual à do portal para o mesmo retrato do ledger.

O retrato (``support.retrato``) é o histórico capturado do ledger de referência só com
``GET``. O carregador o grava no SQLite mantendo o ``id`` e o teste compara, por fonte,
plano, vigentes e excluídas com o que o ledger de referência respondeu.

* ``retrato-sintetico``: histórico inventado cujo gabarito foi tirado do portal
  efêmero por ``support/make_golden.py``. Roda sempre.
* ``QUANTILICA_RETRATO_DIR``: pasta de um retrato real. Sem a variável, pula.
"""

from __future__ import annotations

import json
import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from support import retrato
from support.api import Api

from quantilica.runner.ledger import db
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys

SYNTHETIC = Path(__file__).resolve().parent.parent / "fixtures" / "retrato-sintetico"
REAL_MOTIVE = (
    "defina QUANTILICA_RETRATO_DIR com um retrato (formato no docstring de "
    "tests/support/retrato.py)"
)
PAGE = 1000

PLAN_FIELDS = (
    "signature",
    "count",
    "size_bytes",
    "without_size",
    "excluded",
    "path_excluded",
)
ROW_FIELDS = (
    "path", "sha256", "version_id", "dataset_id", "source_id", "observed_at",
    "size_bytes",
)  # fmt: skip
EXCLUSION_FIELDS = (
    "kind", "sha256", "original_path", "reason", "note", "use_previous", "created_at",
)  # fmt: skip
EXCEPTION_FIELDS = (
    "path",
    "source_id",
    "motivo",
    "criado_por",
    "criado_em",
    "expira_em",
)


def _folders() -> list[Any]:
    real = os.environ.get("QUANTILICA_RETRATO_DIR")
    return [
        pytest.param(SYNTHETIC, id="sintetico"),
        pytest.param(
            Path(real) if real else None,
            id="real",
            marks=[] if real else pytest.mark.skip(reason=REAL_MOTIVE),
        ),
    ]


def _project(
    rows: list[dict[str, Any]], fields: tuple[str, ...]
) -> list[tuple[Any, ...]]:
    return [tuple(row[f] for f in fields) for row in rows]


def _first_difference(mine: list[Any], theirs: list[Any]) -> str:
    if len(mine) != len(theirs):
        return f"tamanhos diferentes: {len(mine)} contra {len(theirs)}"
    for number, (a, b) in enumerate(zip(mine, theirs, strict=True)):
        if a != b:
            return f"primeira diferença na posição {number}"
    return "iguais"


def _all(api: Api, route: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Todas as páginas de uma listagem de vigentes (``after`` e ``signature``)."""
    head: dict[str, Any] | None = None
    rows: list[dict[str, Any]] = []
    after = None
    while True:
        query = f"limit={PAGE}"
        if after is not None:
            query += f"&after={_quote(after)}&signature={head['signature']}"  # type: ignore[index]
        resp = api.get(f"{route}{'&' if '?' in route else '?'}{query}")
        assert resp.status == 200, resp.raw
        body = resp.json
        head = head or body
        rows.extend(body["data"])
        after = body["meta"]["next_after"]
        if after is None:
            return head, rows


def _quote(text: str) -> str:
    from urllib.parse import quote

    return quote(text, safe="")


@pytest.fixture
def loaded(
    request: pytest.FixtureRequest, tmp_path: Path
) -> tuple[retrato.Retrato, Api]:
    folder: Path = request.param
    path = str(tmp_path / "ledger.db")
    snapshot = retrato.load(folder, path)
    stamp = snapshot.exceptions["meta"]["generated_at"]
    clock = ManualClock(datetime.fromisoformat(stamp))
    key = HostKeys(path, clock=clock).create("retrato", collect=list(snapshot.sources))
    return snapshot, Api(LedgerServer(path, clock=clock), key)


def _compare_source(api: Api, source: str, expected: retrato.Gabarito) -> None:
    plan = api.get(f"/sources/{source}/plan")
    assert plan.status == 200
    assert _project([plan.json], PLAN_FIELDS) == _project([expected.plan], PLAN_FIELDS)
    for view, rows in (("current", expected.current), ("excluded", expected.excluded)):
        head, mine = _all(api, f"/sources/{source}/current?view={view}")
        theirs = _project(rows, ROW_FIELDS)
        assert head["signature"] == expected.plan["signature"]
        assert head["count"] == expected.plan["count"], view
        assert head["excluded"] == expected.plan["excluded"], view
        assert head["path_excluded"] == expected.plan["path_excluded"], view
        got = _project(mine, ROW_FIELDS)
        assert got == theirs, f"{source} {view}: {_first_difference(got, theirs)}"


@pytest.mark.parametrize("loaded", _folders(), indirect=True)
def test_current_equals_portal_snapshot(
    loaded: tuple[retrato.Retrato, Api],
) -> None:
    snapshot, api = loaded
    assert snapshot.versions > 0
    for source, expected in snapshot.sources.items():
        _compare_source(api, source, expected)
    for names, (plan, rows) in snapshot.pairs.items():
        joined = ",".join(names)
        resp = api.get(f"/plan?sources={joined}")
        assert resp.status == 200
        assert resp.json["sources"] == plan["sources"]
        assert list(resp.json["sources"]) == list(names)
        head, mine = _all(api, f"/current?sources={joined}")
        assert head["plans"] == plan["sources"]
        got, theirs = _project(mine, ROW_FIELDS), _project(rows, ROW_FIELDS)
        assert got == theirs, f"{joined}: {_first_difference(got, theirs)}"


@pytest.mark.parametrize("loaded", _folders(), indirect=True)
def test_policy_equals_portal_snapshot(loaded: tuple[retrato.Retrato, Api]) -> None:
    snapshot, api = loaded
    rows: list[dict[str, Any]] = []
    offset = 0
    while True:
        resp = api.get(f"/exclusions?limit=1000&offset={offset}")
        assert resp.status == 200
        rows.extend(resp.json["data"])
        offset += 1000
        if offset >= resp.json["meta"]["total"]:
            break
    key = lambda r: (r["kind"], r["sha256"], r["original_path"] or "")  # noqa: E731
    got = _project(sorted(rows, key=key), EXCLUSION_FIELDS)
    theirs = _project(sorted(snapshot.exclusions, key=key), EXCLUSION_FIELDS)
    assert got == theirs, _first_difference(got, theirs)
    resp = api.get("/exceptions?include_expired=true")
    assert resp.status == 200
    expected = snapshot.exceptions
    assert _project(resp.json["data"], EXCEPTION_FIELDS) == _project(
        expected["data"], EXCEPTION_FIELDS
    )
    for name in ("count", "active_count", "sha256"):
        assert resp.json["meta"][name] == expected["meta"][name], name


# --- o carregador recusa o que não é um retrato atômico ----------------------------


def _copy(tmp_path: Path) -> Path:
    target = tmp_path / "copia"
    shutil.copytree(SYNTHETIC, target)
    return target


def _one_source(folder: Path) -> Path:
    return next(
        p for p in sorted(folder.iterdir()) if (p / "plano-antes.json").exists()
    )


def test_loader_loads_the_synthetic_snapshot(tmp_path: Path) -> None:
    snapshot = retrato.load(SYNTHETIC, str(tmp_path / "ledger.db"))
    assert len(snapshot.sources) == 4
    conn = db.connect(str(tmp_path / "ledger.db"))
    try:
        assert conn.execute("SELECT count(*) FROM file_version").fetchone()[0] == (
            snapshot.versions
        )
        assert conn.execute("SELECT count(DISTINCT sha256) FROM artifact").fetchone()[0]
        ids = [r[0] for r in conn.execute("SELECT id FROM file_version ORDER BY id")]
        assert ids == sorted(set(ids)) and ids[0] >= 1
        assert (
            conn.execute(
                "SELECT count(*) FROM file_version WHERE key_id IS NOT NULL"
            ).fetchone()[0]
            == 0
        )
    finally:
        conn.close()


def test_loader_refuses_a_missing_folder_or_without_sources(tmp_path: Path) -> None:
    with pytest.raises(retrato.RetratoInvalido, match="não é uma pasta"):
        retrato.read(tmp_path / "nada")
    (tmp_path / "vazia").mkdir()
    with pytest.raises(retrato.RetratoInvalido, match="nenhuma fonte"):
        retrato.read(tmp_path / "vazia")


def test_loader_refuses_a_source_without_the_plan_file(tmp_path: Path) -> None:
    folder = _copy(tmp_path)
    (_one_source(folder) / "plano-depois.json").unlink()
    with pytest.raises(retrato.RetratoInvalido, match="plano-depois.json"):
        retrato.read(folder)
    folder = _copy(tmp_path / "outra")
    (_one_source(folder) / "plano-antes.json").unlink()
    with pytest.raises(retrato.RetratoInvalido):
        retrato.read(folder)


def test_loader_refuses_a_signature_that_changed_during_the_capture(
    tmp_path: Path,
) -> None:
    folder = _copy(tmp_path)
    plan = _one_source(folder) / "plano-depois.json"
    body = json.loads(plan.read_text())
    body["signature"] = "0" * 64
    plan.write_text(json.dumps(body))
    with pytest.raises(retrato.RetratoInvalido, match="mudou durante a captura"):
        retrato.read(folder)


def test_loader_refuses_lists_that_do_not_match_the_plan(tmp_path: Path) -> None:
    folder = _copy(tmp_path)
    for name in ("plano-antes.json", "plano-depois.json"):
        plan = _one_source(folder) / name
        body = json.loads(plan.read_text())
        body["signature"] = "1" * 64
        plan.write_text(json.dumps(body))
    with pytest.raises(retrato.RetratoInvalido, match="vigentes diferem do plano"):
        retrato.read(folder)
    folder = _copy(tmp_path / "outra")
    page = _one_source(folder) / "vigentes-p1.json"
    body = json.loads(page.read_text())
    body["meta"]["total"] += 1
    page.write_text(json.dumps(body))
    with pytest.raises(retrato.RetratoInvalido, match="divergem"):
        retrato.read(folder)
