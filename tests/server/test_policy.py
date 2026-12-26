"""Política (rotas 16 a 24): exclusões, exceções, auditoria e autorização."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any

import pytest
from quantilica.core.ledger_contract import (
    DeletedException,
    DeletedPath,
    DeletedSha,
    ExceptionPutResponse,
    ExceptionsResponse,
    ExclusionsResponse,
    ImportedExceptions,
    PutResponse,
)
from support import factories
from support.api import Api

from quantilica.runner.ledger import db, policy
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import LedgerServer
from quantilica.runner.ledger.keys import HostKeys

SHA = factories.sha_of("conteudo-a")
SHA_B = factories.sha_of("conteudo-b")
PATH = "fonte-a/arquivo.csv"


@pytest.fixture
def key_p(db_path: str, clock: ManualClock) -> str:
    return HostKeys(db_path, clock=clock).create(
        "host-politica", collect=("fonte-a",), policy=True
    )


@pytest.fixture
def papi(server: LedgerServer, key_p: str) -> Api:
    return Api(server, key_p)


def _query(db_path: str, sql: str, *args: Any) -> list[tuple]:
    conn = db.connect(db_path)
    try:
        return conn.execute(sql, args).fetchall()
    finally:
        conn.close()


def _audit(db_path: str) -> list[dict[str, Any]]:
    conn = db.connect(db_path)
    try:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM audit ORDER BY id").fetchall()
    finally:
        conn.close()
    return [{**dict(r), "details": json.loads(r["details"])} for r in rows]


def _seed_version(db_path: str, path: str = PATH, sha: str = SHA) -> None:
    conn = db.connect(db_path)
    try:
        with db.write(conn):
            factories.seed_version(conn, original_path=path, sha256=sha)
    finally:
        conn.close()


# --- autorização ---------------------------------------------------------------

WRITES = [
    ("PUT", f"/exclusions/sha/{SHA}", {"reason": "r"}),
    ("DELETE", f"/exclusions/sha/{SHA}", None),
    ("PUT", "/exclusions/path", {"original_path": PATH, "sha256": SHA, "reason": "r"}),
    ("DELETE", f"/exclusions/path?original_path={PATH}&sha256={SHA}", None),
    ("POST", "/exceptions", {"path": PATH, "motivo": "m"}),
    ("DELETE", f"/exceptions?path={PATH}", None),
    ("POST", "/exceptions/import", {"text": PATH, "motivo": "m"}),
]


@pytest.mark.parametrize(("method", "path", "body"), WRITES)
def test_writes_need_the_policy_flag(
    api: Api, db_path: str, method: str, path: str, body: Any
) -> None:
    resp = api.call(method, path, body)
    assert resp.status == 403
    assert resp.problem_type == "forbidden"
    assert resp.json["title"] == "Acesso negado"
    assert _audit(db_path) == []


@pytest.mark.parametrize(("method", "path", "body"), WRITES)
def test_writes_without_credentials_are_401(
    api: Api, method: str, path: str, body: Any
) -> None:
    assert api.call(method, path, body, key=None).status == 401


def test_reads_are_open_to_any_valid_key(api: Api, db_path: str) -> None:
    assert api.get("/exclusions").status == 200
    assert api.get("/exceptions").status == 200
    assert api.get("/exclusions", key=None).status == 401


def test_a_revoked_key_loses_policy_even_while_waiting(
    db_path: str, clock: ManualClock, key_p: str, papi: Api
) -> None:
    key_id = key_p.split(".")[1]
    HostKeys(db_path, clock=clock).revoke(key_id)
    assert papi.put(f"/exclusions/sha/{SHA}", {"reason": "r"}).status == 403
    assert _audit(db_path) == []


# --- exclusão por conteúdo -----------------------------------------------------


def test_put_sha_creates_then_updates(papi: Api, db_path: str, clock: ManualClock):
    resp = papi.put(f"/exclusions/sha/{SHA.upper()}", {"reason": " ruim ", "note": "n"})
    assert resp.status == 201
    PutResponse.model_validate(resp.json)
    assert resp.json == {
        "created": True,
        "data": {
            "kind": "sha",
            "sha256": SHA,
            "original_path": None,
            "reason": "ruim",
            "note": "n",
            "use_previous": False,
            "created_at": "2026-01-01T00:00:00Z",
        },
    }
    clock.advance(hours=1)
    resp = papi.put(f"/exclusions/sha/{SHA}", {"reason": "outro", "use_previous": True})
    assert resp.status == 200
    assert resp.json["created"] is False
    data = resp.json["data"]
    assert data["reason"] == "outro"
    assert data["note"] is None
    assert data["use_previous"] is True
    assert data["created_at"] == "2026-01-01T00:00:00Z"  # a criação não muda
    assert len(_query(db_path, "SELECT 1 FROM file_exclusion")) == 1


def test_put_sha_validation(papi: Api, db_path: str) -> None:
    bad = papi.put("/exclusions/sha/xyz", {"reason": "r"})
    assert bad.status == 422
    assert bad.json["title"] == "Dados inválidos"
    assert "SHA-256 inválido" in bad.json["detail"]
    # O SHA do caminho vem antes do corpo.
    assert papi.put("/exclusions/sha/xyz", raw=b"{").status == 422
    assert papi.put(f"/exclusions/sha/{SHA}", raw=b"{").status == 400
    empty = papi.put(f"/exclusions/sha/{SHA}", {"reason": "  "})
    assert empty.status == 422
    assert empty.json["errors"][0]["field"] == "reason"
    assert papi.put(f"/exclusions/sha/{SHA}", {"reason": "r", "x": 1}).status == 422
    assert _audit(db_path) == []


def test_put_sha_payload_too_large(server: LedgerServer, papi: Api) -> None:
    raw = b" " * (server.max_body_bytes + 1)
    resp = papi.put(f"/exclusions/sha/{SHA}", raw=raw)
    assert resp.status == 413
    assert resp.problem_type == "payload-too-large"


def test_delete_sha(papi: Api, db_path: str) -> None:
    papi.put(f"/exclusions/sha/{SHA}", {"reason": "r"})
    resp = papi.delete(f"/exclusions/sha/{SHA}")
    assert resp.status == 200
    DeletedSha.model_validate(resp.json)
    assert resp.json == {"deleted": True, "sha256": SHA}
    assert _query(db_path, "SELECT 1 FROM file_exclusion") == []
    missing = papi.delete(f"/exclusions/sha/{SHA}")
    assert missing.status == 404
    assert missing.problem_type == "not-found"
    assert missing.json["detail"] == f"Exclusão não encontrada: {SHA}"
    assert papi.delete("/exclusions/sha/zz").status == 422


# --- exclusão por caminho ------------------------------------------------------


def test_put_path_needs_a_version_of_the_pair(papi: Api, db_path: str) -> None:
    body = {"original_path": PATH, "sha256": SHA, "reason": "r"}
    resp = papi.put("/exclusions/path", body)
    assert resp.status == 422
    assert resp.json["title"] == "Dados inválidos"
    assert resp.json["detail"].startswith(
        f"Nenhuma versão com o caminho {PATH} e o sha256 {SHA} em ingest.file_version"
    )
    assert _query(db_path, "SELECT 1 FROM file_exclusion_path") == []
    assert _audit(db_path) == []
    # Versão do mesmo caminho com outro conteúdo não vale.
    _seed_version(db_path, sha=SHA_B)
    assert papi.put("/exclusions/path", body).status == 422


def test_put_path_creates_updates_and_deletes(
    papi: Api, db_path: str, clock: ManualClock
) -> None:
    _seed_version(db_path)
    body = {"original_path": f"/{PATH}".replace("//", "/"), "sha256": SHA}
    # Caminho com barra inicial não é um caminho relativo do ledger.
    assert papi.put("/exclusions/path", {**body, "reason": "r"}).status == 422
    body = {"original_path": PATH, "sha256": SHA.upper(), "reason": "r", "note": "n"}
    resp = papi.put("/exclusions/path", body)
    assert resp.status == 201
    PutResponse.model_validate(resp.json)
    assert resp.json["data"] == {
        "kind": "path",
        "sha256": SHA,
        "original_path": PATH,
        "reason": "r",
        "note": "n",
        "use_previous": False,
        "created_at": "2026-01-01T00:00:00Z",
    }
    resp = papi.put("/exclusions/path", {**body, "reason": "novo"})
    assert resp.status == 200
    assert resp.json["data"]["reason"] == "novo"
    deleted = papi.delete(f"/exclusions/path?original_path={PATH}&sha256={SHA}")
    assert deleted.status == 200
    DeletedPath.model_validate(deleted.json)
    assert deleted.json == {"deleted": True, "original_path": PATH, "sha256": SHA}
    again = papi.delete(f"/exclusions/path?original_path={PATH}&sha256={SHA}")
    assert again.status == 404
    assert again.json["detail"] == f"Exclusão não encontrada: {PATH} ({SHA})"


def test_delete_path_query_errors(papi: Api) -> None:
    missing = papi.delete("/exclusions/path")
    assert missing.status == 422
    assert missing.json["title"] == "Erro de validação"
    assert missing.json["errors"][0]["loc"] == ["query", "original_path"]
    # A normalização é da rota: 422 "Dados inválidos" com o texto do erro.
    bad_sha = papi.delete(f"/exclusions/path?original_path={PATH}&sha256=zz")
    assert bad_sha.status == 422
    assert bad_sha.json["title"] == "Dados inválidos"
    assert bad_sha.json["detail"] == "SHA-256 inválido: 'zz'"
    bad_path = papi.delete(f"/exclusions/path?original_path=/abs&sha256={SHA}")
    assert bad_path.status == 422
    assert bad_path.json["title"] == "Dados inválidos"
    assert "Caminho relativo inválido" in bad_path.json["detail"]


# --- listagem de exclusões -----------------------------------------------------


def test_list_exclusions_order_paging_and_kind(
    papi: Api, api: Api, db_path: str, clock: ManualClock
) -> None:
    _seed_version(db_path, sha=SHA)
    papi.put(f"/exclusions/sha/{SHA_B}", {"reason": "b"})
    clock.advance(seconds=5)
    papi.put("/exclusions/path", {"original_path": PATH, "sha256": SHA, "reason": "p"})
    clock.advance(seconds=5)
    papi.put(f"/exclusions/sha/{SHA}", {"reason": "a"})
    resp = api.get("/exclusions")  # leitura aberta
    assert resp.status == 200
    ExclusionsResponse.model_validate(resp.json)
    assert [(r["kind"], r["reason"]) for r in resp.json["data"]] == [
        ("sha", "b"),
        ("path", "p"),
        ("sha", "a"),
    ]
    assert resp.json["meta"] == {"count": 3, "total": 3, "limit": 200, "offset": 0}
    page = api.get("/exclusions?limit=1&offset=1").json
    assert [r["reason"] for r in page["data"]] == ["p"]
    assert page["meta"] == {"count": 1, "total": 3, "limit": 1, "offset": 1}
    only = api.get("/exclusions?kind=sha").json
    assert [r["reason"] for r in only["data"]] == ["b", "a"]
    assert only["meta"]["total"] == 2
    assert api.get("/exclusions?kind=path").json["meta"]["total"] == 1


def test_list_exclusions_ties_break_by_sha_then_path(api: Api, db_path: str) -> None:
    conn = db.connect(db_path)
    try:
        with db.write(conn):
            factories.seed_exclusion_sha(conn, sha256=SHA_B)
            factories.seed_exclusion_sha(conn, sha256=SHA)
            factories.seed_exclusion_path(conn, original_path="z/x", sha256=SHA)
            factories.seed_exclusion_path(conn, original_path="a/x", sha256=SHA)
    finally:
        conn.close()
    rows = api.get("/exclusions").json["data"]
    keys = [(r["sha256"], r["original_path"] or "") for r in rows]
    assert keys == sorted(keys)


@pytest.mark.parametrize(
    "query", ["limit=0", "limit=1001", "offset=-1", "kind=x", "limit=a"]
)
def test_list_exclusions_query_errors(api: Api, query: str) -> None:
    resp = api.get(f"/exclusions?{query}")
    assert resp.status == 422
    assert resp.json["title"] == "Erro de validação"


# --- exceções ------------------------------------------------------------------


def test_put_exception_defaults_and_created_by(
    papi: Api, db_path: str, clock: ManualClock
) -> None:
    resp = papi.post("/exceptions", {"path": "bcb/x/*.zip", "motivo": " m "})
    assert resp.status == 201
    ExceptionPutResponse.model_validate(resp.json)
    assert resp.json["data"] == {
        "path": "bcb/x/*.zip",
        "source_id": "bcb",
        "motivo": "m",
        "criado_por": "host-politica",  # o nome da chave
        "criado_em": "2026-01-01T00:00:00Z",
        "expira_em": None,
        "vigente": True,
    }
    clock.advance(hours=2)
    resp = papi.post(
        "/exceptions",
        {
            "path": "bcb/x/*.zip",
            "motivo": "novo",
            "source_id": " outra ",
            "criado_por": "dona",
            "expira_em": "2026-01-02T00:00:00Z",
        },
    )
    assert resp.status == 200
    assert resp.json["created"] is False
    data = resp.json["data"]
    assert (data["source_id"], data["motivo"], data["criado_por"]) == (
        "outra",
        "novo",
        "dona",
    )
    assert data["criado_em"] == "2026-01-01T00:00:00Z"
    assert data["expira_em"] == "2026-01-02T00:00:00Z"
    # Atualizar sem criado_por mantém o anterior; sem expira_em apaga a expiração.
    resp = papi.post("/exceptions", {"path": "bcb/x/*.zip", "motivo": "m3"})
    assert resp.json["data"]["criado_por"] == "dona"
    assert resp.json["data"]["expira_em"] is None


@pytest.mark.parametrize(
    ("given", "stored"),
    [
        ("2026-12-31", "2027-01-01T02:59:59Z"),  # até 23:59:59 em São Paulo
        ("2026-06-15", "2026-06-16T02:59:59Z"),
        ("2026-12-31T10:00:00", "2026-12-31T10:00:00Z"),
        ("2026-12-31T10:00:00Z", "2026-12-31T10:00:00Z"),
        ("2026-12-31 10:00:00+02:00", "2026-12-31T08:00:00Z"),
    ],
)
def test_expiration_forms(papi: Api, given: str, stored: str) -> None:
    resp = papi.post("/exceptions", {"path": "a/b", "motivo": "m", "expira_em": given})
    assert resp.status == 201
    assert resp.json["data"]["expira_em"] == stored


def test_expiration_invalid_is_422(papi: Api, db_path: str) -> None:
    resp = papi.post(
        "/exceptions", {"path": "a/b", "motivo": "m", "expira_em": "ontem"}
    )
    assert resp.status == 422
    assert resp.json["title"] == "Dados inválidos"
    assert resp.json["detail"] == "data de expiração inválida: 'ontem'"
    assert _audit(db_path) == []


def test_exception_validation(papi: Api) -> None:
    bad = papi.post("/exceptions", {"path": "/abs", "motivo": "m"})
    assert bad.status == 422
    assert bad.json["errors"][0]["field"] == "path"
    assert papi.post("/exceptions", {"path": "a", "motivo": " "}).status == 422
    assert papi.post("/exceptions", raw=b"[").status == 400


def test_list_exceptions_digest_and_filters(
    papi: Api, api: Api, db_path: str, clock: ManualClock
) -> None:
    papi.post("/exceptions", {"path": "bcb/b", "motivo": "mb"})
    papi.post("/exceptions", {"path": "ans/a", "motivo": "ma", "criado_por": "x"})
    papi.post(
        "/exceptions",
        {"path": "bcb/c", "motivo": "vence", "expira_em": "2026-01-01T01:00:00Z"},
    )
    clock.advance(hours=2)
    resp = api.get("/exceptions")  # leitura aberta
    assert resp.status == 200
    ExceptionsResponse.model_validate(resp.json)
    assert [i["path"] for i in resp.json["data"]] == ["ans/a", "bcb/b"]  # sem a vencida
    meta = resp.json["meta"]
    assert (meta["count"], meta["active_count"]) == (2, 2)
    assert meta["generated_at"] == "2026-01-01T02:00:00Z"
    expected = hashlib.sha256()
    for item in resp.json["data"]:
        record = {
            k: item[k]
            for k in (
                "path",
                "source_id",
                "motivo",
                "criado_por",
                "criado_em",
                "expira_em",
            )
        }
        line = json.dumps(
            record, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        expected.update(line.encode() + b"\n")
    assert meta["sha256"] == expected.hexdigest()
    # Com as expiradas: a lista cresce, o resumo continua sendo o das vigentes.
    full = api.get("/exceptions?include_expired=true").json
    assert [i["path"] for i in full["data"]] == ["ans/a", "bcb/b", "bcb/c"]
    assert [i["vigente"] for i in full["data"]] == [True, True, False]
    assert (full["meta"]["count"], full["meta"]["active_count"]) == (3, 2)
    assert full["meta"]["sha256"] == meta["sha256"]
    only = api.get("/exceptions?source_id=bcb").json
    assert [i["path"] for i in only["data"]] == ["bcb/b"]
    empty = api.get("/exceptions?source_id=nada").json
    assert empty["data"] == []
    assert empty["meta"]["sha256"] == hashlib.sha256().hexdigest()


def test_exception_expiring_exactly_now_is_not_active(
    papi: Api, clock: ManualClock
) -> None:
    papi.post(
        "/exceptions",
        {"path": "a/b", "motivo": "m", "expira_em": "2026-01-01T00:00:00Z"},
    )
    assert papi.get("/exceptions").json["data"] == []


def test_delete_exception(papi: Api, db_path: str) -> None:
    papi.post("/exceptions", {"path": "a/b", "motivo": "m"})
    resp = papi.delete("/exceptions?path=a/b")
    assert resp.status == 200
    DeletedException.model_validate(resp.json)
    assert resp.json == {"deleted": True, "path": "a/b"}
    missing = papi.delete("/exceptions?path=a/b")
    assert missing.status == 404
    assert missing.json["detail"] == "Exceção não encontrada: a/b"
    assert papi.delete("/exceptions").status == 422
    bad = papi.delete("/exceptions?path=/abs")
    assert bad.status == 422
    assert bad.json["title"] == "Dados inválidos"


# --- importação ----------------------------------------------------------------

TEXT = """\
# Motivo do primeiro bloco
# continua aqui
bcb/a.zip
bcb/b.zip

sem-comentario/c.zip
# outro bloco
ans/d.zip
bcb/a.zip
"""


def test_import_comment_becomes_the_reason_and_is_idempotent(
    papi: Api, db_path: str
) -> None:
    resp = papi.post(
        "/exceptions/import",
        {"text": TEXT, "motivo": "padrão", "expira_em": "2026-12-31"},
    )
    assert resp.status == 200
    ImportedExceptions.model_validate(resp.json)
    assert resp.json == {"added": 4, "existing": 0}
    rows = {
        r[0]: r[1:]
        for r in _query(
            db_path,
            "SELECT path, source_id, motivo, criado_por, expira_em FROM lake_exception",
        )
    }
    assert rows["bcb/a.zip"][:3] == (
        "bcb",
        "Motivo do primeiro bloco continua aqui",
        "host-politica",
    )
    assert rows["bcb/b.zip"][1] == "Motivo do primeiro bloco continua aqui"
    assert rows["sem-comentario/c.zip"][1] == "padrão"
    assert rows["ans/d.zip"][:2] == ("ans", "outro bloco")
    assert rows["ans/d.zip"][3].startswith("2027-01-01T02:59:59")
    again = papi.post("/exceptions/import", {"text": TEXT, "motivo": "padrão"})
    assert again.json == {"added": 0, "existing": 4}
    audit = _audit(db_path)
    assert [a["action"] for a in audit] == ["ingest_excecoes_importadas"] * 2
    assert audit[0]["details"]["caminhos"] == [
        "bcb/a.zip",
        "bcb/b.zip",
        "sem-comentario/c.zip",
        "ans/d.zip",
    ]
    assert audit[1]["details"]["added"] == 0


def test_import_forced_source_and_created_by(papi: Api, db_path: str) -> None:
    papi.post(
        "/exceptions/import",
        {"text": "a/b", "motivo": "m", "source_id": "fixa", "criado_por": "quem"},
    )
    assert _query(db_path, "SELECT source_id, criado_por FROM lake_exception") == [
        ("fixa", "quem")
    ]


def test_import_invalid_line_is_422_and_writes_nothing(papi: Api, db_path: str) -> None:
    resp = papi.post("/exceptions/import", {"text": "ok/a\n/absoluto\n", "motivo": "m"})
    assert resp.status == 422
    assert resp.json["title"] == "Dados inválidos"
    assert resp.json["detail"].startswith("linha 2: ")
    assert _query(db_path, "SELECT 1 FROM lake_exception") == []
    assert _audit(db_path) == []
    bad = papi.post(
        "/exceptions/import", {"text": "a/b", "motivo": "m", "expira_em": "x"}
    )
    assert bad.status == 422


def test_read_exceptions_text_unit() -> None:
    got = policy.read_exceptions_text("# c\na/b\n# d\na/c\n\nz/q", "pad")
    assert [(e.path, e.reason) for e in got] == [
        ("a/b", "c"),
        ("a/c", "d"),
        ("z/q", "pad"),
    ]


# --- auditoria -----------------------------------------------------------------


def test_every_write_is_audited(
    papi: Api, db_path: str, key_p: str, clock: ManualClock
) -> None:
    _seed_version(db_path)
    headers = {"X-Actor": "Fulana <script>"}
    papi.call("PUT", f"/exclusions/sha/{SHA}", {"reason": "r"}, headers=headers)
    papi.put(f"/exclusions/sha/{SHA}", {"reason": "r2", "use_previous": True})
    papi.put("/exclusions/path", {"original_path": PATH, "sha256": SHA, "reason": "p"})
    papi.post("/exceptions", {"path": "a/b", "motivo": "m"})
    papi.delete("/exceptions?path=a/b")
    papi.delete(f"/exclusions/sha/{SHA}")
    papi.delete(f"/exclusions/path?original_path={PATH}&sha256={SHA}")
    audit = _audit(db_path)
    assert [(a["action"], a["target_type"], a["target_id"]) for a in audit] == [
        ("ingest_exclusao_gravada", "ingest_file_exclusion", SHA),
        ("ingest_exclusao_gravada", "ingest_file_exclusion", SHA),
        ("ingest_exclusao_gravada", "ingest_file_exclusion_path", f"{PATH}#{SHA}"),
        ("ingest_excecao_gravada", "ingest_lake_exception", "a/b"),
        ("ingest_excecao_removida", "ingest_lake_exception", "a/b"),
        ("ingest_exclusao_removida", "ingest_file_exclusion", SHA),
        ("ingest_exclusao_removida", "ingest_file_exclusion_path", f"{PATH}#{SHA}"),
    ]
    first, second = audit[0], audit[1]
    assert first["actor"] == "host-politica"
    assert first["key_id"] == key_p.split(".")[1]
    assert first["declared"] == "Fulana script"  # limpo como o portal faz
    assert second["declared"] is None
    assert first["at"] == "2026-01-01T00:00:00.000000Z"
    assert first["details"] == {
        "criada": True,
        "motivo": "r",
        "nota": None,
        "use_previous": False,
        "antes": None,
    }
    assert second["details"]["criada"] is False
    assert second["details"]["antes"]["reason"] == "r"
    assert audit[3]["details"]["antes"] is None
    assert audit[4]["details"]["antes"]["path"] == "a/b"
    assert audit[5]["details"]["antes"]["kind"] == "sha"
    assert audit[6]["details"]["antes"]["original_path"] == PATH


def test_audit_never_holds_the_key_text(papi: Api, db_path: str, key_p: str) -> None:
    papi.put(f"/exclusions/sha/{SHA}", {"reason": "r"})
    secret = key_p.split(".")[2]
    blob = json.dumps(_audit(db_path))
    assert secret not in blob


def test_rejected_and_failed_writes_leave_no_audit(papi: Api, db_path: str) -> None:
    papi.delete(f"/exclusions/sha/{SHA}")  # 404
    papi.delete("/exceptions?path=a/b")  # 404
    assert _audit(db_path) == []


# --- relógio e atomicidade -----------------------------------------------------


def test_clock_is_read_after_the_lock(
    db_path: str, key_p: str, papi: Api, clock: ManualClock
) -> None:
    """O relógio é lido depois do ``BEGIN IMMEDIATE``: a espera não o encurta."""
    held: list[bool] = []
    real = clock.now

    def spy():
        other = db.connect(db_path, busy_timeout_ms=0)
        try:
            other.execute("BEGIN IMMEDIATE")
            other.execute("ROLLBACK")
            held.append(False)
        except sqlite3.OperationalError:
            held.append(True)  # a trava de escrita já estava segurada
        finally:
            other.close()
        return real()

    clock.now = spy  # type: ignore[method-assign]
    assert papi.put(f"/exclusions/sha/{SHA}", {"reason": "r"}).status == 201
    assert held == [True]


def test_a_failure_in_the_audit_rolls_the_write_back(
    papi: Api, db_path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom(*args: Any, **kwargs: Any) -> None:
        raise sqlite3.IntegrityError("falha forçada")

    monkeypatch.setattr(policy, "_audit", boom)
    assert papi.put(f"/exclusions/sha/{SHA}", {"reason": "r"}).status >= 500
    assert _query(db_path, "SELECT 1 FROM file_exclusion") == []


# --- efeito sobre a vigente ----------------------------------------------------


def test_an_exclusion_changes_the_current_plan(
    papi: Api, db_path: str, clock: ManualClock
) -> None:
    """A exclusão escrita pela rota entra no token do plano (o cache não envelhece)."""
    conn = db.connect(db_path)
    try:
        with db.write(conn):
            factories.seed_version(
                conn,
                original_path="fonte-a/x.csv",
                sha256=SHA,
                source_id="fonte-a",
                observed_at="2026-01-01T00:00:00.000000Z",
            )
            factories.seed_version(
                conn,
                original_path="fonte-a/x.csv",
                sha256=SHA_B,
                source_id="fonte-a",
                observed_at="2026-01-01T01:00:00.000000Z",
            )
    finally:
        conn.close()
    before = papi.get("/sources/fonte-a/current")
    assert before.status == 200
    assert [i["sha256"] for i in before.json["data"]] == [SHA_B]
    papi.put(f"/exclusions/sha/{SHA_B}", {"reason": "r", "use_previous": True})
    after = papi.get("/sources/fonte-a/current")
    assert after.json["signature"] != before.json["signature"]
    assert [i["sha256"] for i in after.json["data"]] == [SHA]
    # Só trocar use_previous (nenhuma versão muda) também muda a assinatura.
    papi.put(f"/exclusions/sha/{SHA_B}", {"reason": "r", "use_previous": False})
    third = papi.get("/sources/fonte-a/current")
    assert third.json["signature"] != after.json["signature"]
    papi.delete(f"/exclusions/sha/{SHA_B}")
    assert [i["sha256"] for i in papi.get("/sources/fonte-a/current").json["data"]] == [
        SHA_B
    ]
