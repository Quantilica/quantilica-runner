"""Leituras (rotas 9 a 15): lookup, plano, vigentes, última versão e órfãos."""

from __future__ import annotations

import sqlite3
from datetime import timedelta
from typing import Any

import pytest
from quantilica.core.ledger import (
    Exclusions,
    plan_across_sources,
    plan_signature,
    select_current,
)
from quantilica.core.ledger_contract import Limits
from support.api import Api
from support.factories import (
    T0,
    seed_artifact,
    seed_exclusion_sha,
    seed_version,
    sha_of,
)

from quantilica.runner.ledger import clock, db, plan, reads
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import LedgerServer

FONTE = "fonte-a"


def at(minutes: int = 0, micro: int = 0) -> str:
    return clock.to_db(T0 + timedelta(minutes=minutes, microseconds=micro))


def add(
    conn: sqlite3.Connection,
    path: str,
    content: str,
    minute: int = 0,
    source: str = FONTE,
    **kw: Any,
) -> int:
    with db.write(conn):
        return seed_version(
            conn,
            original_path=path,
            sha256=sha_of(content),
            observed_at=at(minute),
            source_id=source,
            **kw,
        )


def current(api: Api, path: str = f"/sources/{FONTE}/current", **kw: Any) -> Any:
    return api.get(path, **kw)


# --- etag_matches --------------------------------------------------------------


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ('"abc"', True),
        ('W/"abc"', True),
        ('"x", "abc"', True),
        ('"x",W/"abc"', True),
        ('"abd"', False),
        ("abc", False),
        ("", False),
        (None, False),
    ],
)
def test_etag_matches(header: str | None, expected: bool) -> None:
    assert reads.etag_matches('"abc"', header) is expected


# --- lookup --------------------------------------------------------------------


def test_lookup_ordena_do_mais_novo_ao_mais_antigo_e_so_verificadas(
    api: Api, conn: sqlite3.Connection
) -> None:
    v1 = add(conn, "a/x.csv", "1", 1, verified=True, gdrive_path="a/x.csv")
    v2 = add(conn, "a/x.csv", "2", 2, verified=True, gdrive_path="_versoes/a/x.csv/2")
    add(conn, "a/x.csv", "3", 3)  # não verificada: não aparece
    add(conn, "a/y.csv", "4", 4)
    r = api.post("/plan/lookup", {"paths": ["a/x.csv", "a/y.csv", "a/z.csv"]})
    assert r.status == 200
    body = r.json
    assert list(body) == ["paths", "urls"]
    assert list(body["paths"]) == ["a/x.csv"]
    got = body["paths"]["a/x.csv"]
    assert [i["version_id"] for i in got] == [v2, v1]
    assert got[0]["sha256"] == sha_of("2")
    assert got[0]["observed_at"] == "2026-01-01T12:02:00Z"
    assert got[0]["last_seen_at"] == "2026-01-01T12:00:00Z"
    assert got[0]["last_modified"] is None
    assert got[0]["size_bytes"] is None
    assert "manifest" not in got[0]
    assert body["urls"] == {}


def test_lookup_desempata_por_id_e_data_com_fracao(
    api: Api, conn: sqlite3.Connection
) -> None:
    a = add(conn, "p.csv", "a", 1, verified=True, gdrive_path="p.csv")
    b = add(conn, "p.csv", "b", 1, verified=True, gdrive_path="_versoes/p.csv/b")
    with db.write(conn):
        c = seed_version(
            conn,
            original_path="p.csv",
            sha256=sha_of("c"),
            observed_at=at(1, 500000),
            source_id=FONTE,
            verified=True,
            gdrive_path="_versoes/p.csv/c",
        )
    r = api.post("/plan/lookup", {"paths": ["p.csv"]})
    got = r.json["paths"]["p.csv"]
    assert [i["version_id"] for i in got] == [c, b, a]
    assert got[0]["observed_at"] == "2026-01-01T12:01:00.500000Z"
    assert got[1]["observed_at"] == "2026-01-01T12:01:00Z"


def test_lookup_manifesto_e_urls(api: Api, conn: sqlite3.Connection) -> None:
    add(
        conn,
        "a.csv",
        "1",
        1,
        verified=True,
        gdrive_path="a.csv",
        manifest={"k": [1, 2]},
        url="http://x/a",
    )
    add(conn, "b.csv", "2", 2, source="outra", verified=True, url="http://x/a")
    r = api.post(
        "/plan/lookup",
        {"paths": ["a.csv"], "urls": ["http://x/a", "http://x/z"],
         "source_id": FONTE, "manifest": True},
    )  # fmt: skip
    body = r.json
    assert body["paths"]["a.csv"][0]["manifest"] == {"k": [1, 2]}
    assert list(body["urls"]) == ["http://x/a"]
    assert len(body["urls"]["http://x/a"]) == 1
    assert set(body["urls"]["http://x/a"][0]) == {
        "size_bytes",
        "created_at",
        "observed_at",
        "last_seen_at",
    }


def test_lookup_erros(api: Api, clock: ManualClock, db_path: str, key_a: str) -> None:
    assert api.post("/plan/lookup", {"urls": ["http://x"]}).status == 422
    assert api.post("/plan/lookup", raw=b"{").status == 400
    small = Api(
        LedgerServer(db_path, clock=clock, limits=Limits(lookup_max_items=2)), key_a
    )
    r = small.post("/plan/lookup", {"paths": ["a", "b", "c"]})
    assert r.status == 413
    assert r.problem_type == "batch-too-large"
    assert r.json["limit"] == 2
    assert r.json["title"] == "Lote grande demais"
    assert small.post("/plan/lookup", {"paths": ["a", "b"]}).status == 200
    assert api.post("/plan/lookup", {"paths": []}, key=None).status == 401


# --- versions/latest -----------------------------------------------------------


def test_latest_version(api: Api, conn: sqlite3.Connection) -> None:
    add(conn, "d/1.csv", "1", 1, dataset_id="ds", manifest={"n": 1}, verified=True,
        gdrive_path="d/1.csv")  # fmt: skip
    nova = add(conn, "d/2.csv", "2", 2, dataset_id="ds", manifest={"n": 2})
    add(conn, "d/3.csv", "3", 3, dataset_id="ds")  # sem manifesto
    r = api.get("/versions/latest?source_id=fonte-a&dataset_id=ds")
    assert r.status == 200
    data = r.json["data"]
    assert data["version_id"] == nova
    assert data["manifest"] == {"n": 2}
    assert data["verified"] is False
    assert data["observed_at"] == "2026-01-01T12:02:00Z"
    assert data["source_id"] == FONTE
    assert data["dataset_id"] == "ds"
    r = api.get("/versions/latest?source_id=fonte-a&dataset_id=ds&verified_only=true")
    assert r.json["data"]["original_path"] == "d/1.csv"
    assert r.json["data"]["verified"] is True


def test_latest_version_404_e_422(api: Api) -> None:
    r = api.get("/versions/latest?source_id=x&dataset_id=y")
    assert r.status == 404
    assert r.json["title"] == "Não encontrado"
    assert r.json["detail"] == "Sem versão com manifesto para x/y."
    r = api.get("/versions/latest")
    assert r.status == 422
    assert r.json["title"] == "Erro de validação"
    assert r.json["errors"][0]["loc"] == ["query", "source_id"]


# --- orphans -------------------------------------------------------------------


def seed_orphans(conn: sqlite3.Connection) -> None:
    for i in range(5):
        add(conn, f"o/{i}.csv", f"a{i}", 1, verified=True, gdrive_path=f"o/{i}.csv")
        add(conn, f"o/{i}.csv", f"b{i}", 2, verified=True,
            gdrive_path=f"_versoes/o/{i}.csv/b", manifest={"i": i})  # fmt: skip
    add(conn, "o/9.csv", "z", 1, source="outra", verified=True)
    add(conn, "o/8.csv", "y", 1)  # não verificada


def test_orphans_paginacao(api: Api, conn: sqlite3.Connection) -> None:
    seed_orphans(conn)
    r = api.get("/orphans?limit=2")
    body = r.json
    assert [g["original_path"] for g in body["data"]] == ["o/0.csv", "o/1.csv"]
    assert body["meta"] == {
        "limit": 2,
        "after": None,
        "count": 2,
        "next_after": "o/1.csv",
    }
    first = body["data"][0]["versions"]
    assert [v["sha256"] for v in first] == [sha_of("b0"), sha_of("a0")]
    assert "manifest" not in first[0]
    seen = [g["original_path"] for g in body["data"]]
    after = body["meta"]["next_after"]
    while after:
        page = api.get(f"/orphans?limit=2&after={after}").json
        seen += [g["original_path"] for g in page["data"]]
        after = page["meta"]["next_after"]
    assert seen == [f"o/{i}.csv" for i in range(5)] + ["o/9.csv"]


def test_orphans_fonte_manifesto_e_limite(
    api: Api, conn: sqlite3.Connection, db_path: str, clock: ManualClock, key_a: str
) -> None:
    seed_orphans(conn)
    r = api.get("/orphans?source_id=outra&manifest=true")
    assert [g["original_path"] for g in r.json["data"]] == ["o/9.csv"]
    assert r.json["data"][0]["versions"][0]["manifest"] is None
    r = api.get("/orphans?source_id=fonte-a&manifest=true&limit=1")
    assert r.json["data"][0]["versions"][0]["manifest"] == {"i": 0}
    assert api.get("/orphans?limit=60000").status == 422
    assert api.get("/orphans?limit=0").status == 422
    small = Api(
        LedgerServer(db_path, clock=clock, limits=Limits(lookup_max_items=3)), key_a
    )
    r = small.get("/orphans?limit=50000")
    assert r.json["meta"]["limit"] == 3
    assert r.json["meta"]["count"] == 3
    assert small.get("/orphans").json["meta"]["limit"] == 3


# --- plano ---------------------------------------------------------------------


def populate(conn: sqlite3.Connection) -> None:
    add(conn, "x/1.csv", "1", 1)
    add(conn, "x/1.csv", "1b", 2)
    add(conn, "x/2.csv", "2", 3)
    add(conn, "y/1.csv", "3", 4, source="fonte-b")


def test_plano_da_fonte_igual_ao_core(api: Api, conn: sqlite3.Connection) -> None:
    populate(conn)
    r = api.get(f"/sources/{FONTE}/plan")
    assert r.status == 200
    body = r.json
    assert list(body)[:2] == ["source_id", "generated_at"]
    assert body["generated_at"] == "2026-01-01T00:00:00Z"
    rules = plan.load_exclusions(conn)
    with db.read(conn):
        rows = plan._load_rows(conn, [FONTE])
    chosen = select_current(plan._versions(rows), rules)
    assert body["signature"] == plan_signature(chosen.current)
    assert body["count"] == 2
    assert api.get(f"/sources/{FONTE}/plan").json == body


def test_plano_de_fonte_desconhecida_tem_contagem_zero(api: Api) -> None:
    r = api.get("/sources/nada/plan")
    assert r.status == 200
    assert r.json["count"] == 0
    assert r.json["source_id"] == "nada"


def test_plano_entre_fontes(api: Api, conn: sqlite3.Connection) -> None:
    populate(conn)
    add(conn, "x/2.csv", "2n", 9, source="fonte-b")  # fonte-b ganha x/2.csv
    r = api.get("/plan")
    assert r.status == 200
    sources = r.json["sources"]
    assert list(sources) == ["fonte-a", "fonte-b"]
    with db.read(conn):
        rows = plan._load_rows(conn, None)
    expected = plan_across_sources(plan._versions(rows), Exclusions())
    assert {k: v["signature"] for k, v in sources.items()} == {
        k: v.signature for k, v in expected.items()
    }
    assert sources["fonte-a"]["count"] == 1
    r = api.get("/plan?sources=fonte-b,fonte-a,fonte-b")
    assert list(r.json["sources"]) == ["fonte-b", "fonte-a"]
    r = api.get("/plan?sources=nada")
    assert r.json["sources"]["nada"]["count"] == 0


def test_plano_sources_vazio_e_422_de_dados(api: Api) -> None:
    for bad in ("", ",", " , ,"):
        r = api.get(f"/plan?sources={bad}")
        assert r.status == 422
        assert r.json["title"] == "Dados inválidos"
        assert r.json["detail"] == "sources vazio"
        assert "errors" not in r.json
    r = api.get("/plan?sources=" + "x" * 2001)
    assert r.status == 422
    assert r.json["title"] == "Erro de validação"


# --- vigentes ------------------------------------------------------------------


def populate_many(conn: sqlite3.Connection, n: int = 7) -> list[int]:
    ids = []
    for i in range(n):
        ids.append(
            add(
                conn,
                f"p/{i:02d}.csv",
                f"c{i}",
                i,
                verified=True,
                gdrive_path=f"p/{i:02d}.csv",
                dataset_id="ds",
                url=f"http://u/{i}",
            )  # fmt: skip
        )
    return ids


def test_vigentes_da_fonte(api: Api, conn: sqlite3.Connection) -> None:
    ids = populate_many(conn)
    r = current(api)
    assert r.status == 200
    body = r.json
    assert body["source_id"] == FONTE
    assert body["count"] == 7
    assert body["generated_at"] == "2026-01-01T00:00:00Z"
    assert r.headers["ETag"] == f'"{body["signature"]}"'
    assert [d["version_id"] for d in body["data"]] == ids
    first = body["data"][0]
    assert list(first) == [
        "path", "sha256", "source_id", "size_bytes", "url", "dataset_id",
        "version_id", "observed_at", "gdrive_path", "gdrive_issue",
    ]  # fmt: skip
    assert first["size_bytes"] == 10
    assert first["dataset_id"] == "ds"
    assert first["gdrive_path"] == "p/00.csv"
    assert first["gdrive_issue"] is None
    assert body["meta"] == {
        "view": "current", "count": 7, "total": 7, "limit": 5000,
        "after": None, "next_after": None,
    }  # fmt: skip


def test_paginacao_com_after_e_signature(api: Api, conn: sqlite3.Connection) -> None:
    populate_many(conn)
    first = current(api, f"/sources/{FONTE}/current?limit=3").json
    assert first["meta"]["next_after"] == "p/02.csv"
    assert first["meta"]["total"] == 7
    sig = first["signature"]
    paths = [d["path"] for d in first["data"]]
    after = first["meta"]["next_after"]
    while after:
        page = current(
            api, f"/sources/{FONTE}/current?limit=3&after={after}&signature={sig}"
        ).json
        paths += [d["path"] for d in page["data"]]
        assert page["meta"]["after"] == after
        after = page["meta"]["next_after"]
    assert paths == [f"p/{i:02d}.csv" for i in range(7)]


def test_limit_acima_do_teto_configurado_e_cortado_e_acima_de_50000_e_422(
    conn: sqlite3.Connection, db_path: str, clock: ManualClock, key_a: str
) -> None:
    populate_many(conn)
    small = Api(
        LedgerServer(db_path, clock=clock, limits=Limits(lookup_max_items=4)), key_a
    )
    r = small.get(f"/sources/{FONTE}/current?limit=50000").json
    assert r["meta"]["limit"] == 4
    assert r["meta"]["count"] == 4
    assert r["meta"]["next_after"] == "p/03.csv"
    assert small.get(f"/sources/{FONTE}/current").json["meta"]["limit"] == 4
    r = small.get(f"/sources/{FONTE}/current?limit=60000")
    assert r.status == 422
    assert r.json["title"] == "Erro de validação"
    assert r.json["errors"][0]["loc"] == ["query", "limit"]


def test_signature_diferente_e_412_com_etag(api: Api, conn: sqlite3.Connection) -> None:
    populate_many(conn)
    sig = current(api).json["signature"]
    r = current(api, f"/sources/{FONTE}/current?signature=outra")
    assert r.status == 412
    assert r.problem_type == "conflict"
    assert r.json["title"] == "O plano mudou"
    assert r.json["signature"] == sig
    assert r.headers["ETag"] == f'"{sig}"'
    add(conn, "p/novo.csv", "novo", 50, verified=True, gdrive_path="p/novo.csv")
    r = current(api, f"/sources/{FONTE}/current?signature={sig}")
    assert r.status == 412
    assert r.json["signature"] != sig


def test_304_sem_calcular(
    api: Api, conn: sqlite3.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    populate_many(conn)
    sig = current(api).json["signature"]
    calls: list[int] = []
    original = plan.select_current
    monkeypatch.setattr(
        plan, "select_current", lambda *a, **k: calls.append(1) or original(*a, **k)
    )
    for header in (f'"{sig}"', f'W/"{sig}"', f'"x", "{sig}"'):
        r = current(api, headers={"If-None-Match": header})
        assert r.status == 304
        assert r.raw == b""
        assert r.headers["ETag"] == f'"{sig}"'
    assert calls == []
    assert current(api, headers={"If-None-Match": '"x"'}).status == 200
    # com signature ou with, o 304 antecipado não vale
    r = current(api, f"/sources/{FONTE}/current?signature={sig}",
                headers={"If-None-Match": f'"{sig}"'})  # fmt: skip
    assert r.status == 304  # a comparação final do ETag ainda responde 304
    r = current(api, f"/sources/{FONTE}/current?with=gdrive",
                headers={"If-None-Match": f'"{sig}"'})  # fmt: skip
    assert r.status == 200
    assert r.headers["ETag"].startswith(f'"{sig}.')


def test_304_nao_vale_depois_de_mudar(api: Api, conn: sqlite3.Connection) -> None:
    populate_many(conn)
    sig = current(api).json["signature"]
    add(conn, "p/novo.csv", "novo", 50)
    r = current(api, headers={"If-None-Match": f'"{sig}"'})
    assert r.status == 200
    assert r.json["signature"] != sig


def test_view_excluded_e_manifesto(api: Api, conn: sqlite3.Connection) -> None:
    populate_many(conn, 3)
    with db.write(conn):
        seed_exclusion_sha(conn, sha256=sha_of("c1"))
    add(conn, "p/00.csv", "c0", 99, manifest={"m": 1})  # reobserva a versão vigente
    r = current(api, f"/sources/{FONTE}/current?view=excluded&manifest=true")
    body = r.json
    assert body["meta"]["view"] == "excluded"
    assert [d["path"] for d in body["data"]] == ["p/01.csv"]
    assert body["data"][0]["manifest"] is None
    r = current(api, f"/sources/{FONTE}/current?manifest=true").json
    assert "manifest" in r["data"][0]
    assert r["meta"]["view"] == "current"
    assert r["count"] == 2


def test_gdrive_issues_e_etag_composto(api: Api, conn: sqlite3.Connection) -> None:
    ok = add(conn, "g/ok.csv", "ok", 1, verified=True, gdrive_path="g/ok.csv")
    nao = add(conn, "g/nao.csv", "nao", 2)
    add(conn, "g/outro.csv", "primeiro", 3, verified=True, gdrive_path="g/fis.csv")
    reaproveitado = add(
        conn, "g/reuso.csv", "reuso", 4, verified=True, gdrive_path="g/fis2.csv"
    )
    add(conn, "g/outro2.csv", "sobrescreve", 5, verified=True, gdrive_path="g/fis2.csv")
    ver = add(
        conn, "g/ver.csv", "ver", 6, verified=True, gdrive_path="_versoes/g/ver.csv/x"
    )
    r = current(api, f"/sources/{FONTE}/current?with=gdrive")
    assert r.status == 200
    data = {d["version_id"]: d for d in r.json["data"]}
    assert data[ok]["gdrive_issue"] is None
    assert data[nao]["gdrive_issue"] == "not-verified"
    assert data[nao]["gdrive_path"] is None
    assert data[reaproveitado]["gdrive_issue"] == "reused"
    assert data[reaproveitado]["gdrive_path"] is None
    assert data[ver]["gdrive_path"] == "_versoes/g/ver.csv/x"
    meta = r.json["meta"]
    assert meta["with"] == "gdrive"
    assert r.headers["ETag"] == f'"{r.json["signature"]}.{meta["drive_token"]}"'
    # o drive_token cobre a lista inteira, mesmo com paginação
    paged = current(api, f"/sources/{FONTE}/current?with=gdrive&limit=2").json
    assert paged["meta"]["drive_token"] == meta["drive_token"]
    assert paged["meta"]["total"] == 6
    assert paged["meta"]["next_after"] == paged["data"][-1]["path"]
    nxt = current(
        api,
        f"/sources/{FONTE}/current?with=gdrive&limit=2&after={paged['meta']['next_after']}",
    ).json
    assert nxt["data"][0]["path"] > paged["data"][-1]["path"]
    # 304 pelo ETag composto
    r2 = current(api, f"/sources/{FONTE}/current?with=gdrive",
                 headers={"If-None-Match": r.headers["ETag"]})  # fmt: skip
    assert r2.status == 304
    # conserto do gdrive_path muda o token sem mudar a assinatura
    with db.write(conn):
        conn.execute(
            "UPDATE file_version SET gdrive_path = ? WHERE id = ?",
            ("g/fis3.csv", reaproveitado),
        )
    r3 = current(api, f"/sources/{FONTE}/current?with=gdrive")
    assert r3.json["signature"] == r.json["signature"]
    assert r3.json["meta"]["drive_token"] != meta["drive_token"]


def test_vigentes_de_varias_fontes(api: Api, conn: sqlite3.Connection) -> None:
    add(conn, "c/1.csv", "a", 1, source="fonte-a")
    add(conn, "c/1.csv", "b", 2, source="fonte-b")  # fonte-b fica com o caminho
    add(conn, "c/2.csv", "c", 3, source="fonte-a")
    r = api.get("/current?sources=fonte-b,fonte-a,fonte-b")
    assert r.status == 200
    body = r.json
    assert body["sources"] == ["fonte-b", "fonte-a"]
    assert list(body["plans"]) == ["fonte-b", "fonte-a"]
    assert [(d["path"], d["source_id"]) for d in body["data"]] == [
        ("c/1.csv", "fonte-b"),
        ("c/2.csv", "fonte-a"),
    ]
    assert body["signature"] == r.headers["ETag"].strip('"')
    assert list(body)[:3] == ["sources", "signature", "plans"]
    only_a = current(api, f"/sources/{FONTE}/current").json
    assert [d["path"] for d in only_a["data"]] == ["c/1.csv", "c/2.csv"]
    # 304 também aqui, mas só pela comparação final
    r2 = api.get(
        "/current?sources=fonte-b,fonte-a", headers={"If-None-Match": r.headers["ETag"]}
    )
    assert r2.status == 304
    r3 = api.get("/current?sources=fonte-b,fonte-a&signature=zzz")
    assert r3.status == 412


def test_vigentes_de_varias_fontes_erros(api: Api) -> None:
    r = api.get("/current")
    assert r.status == 422
    assert r.json["errors"][0]["loc"] == ["query", "sources"]
    r = api.get("/current?sources=")
    assert r.status == 422
    assert r.json["title"] == "Erro de validação"
    r = api.get("/current?sources=,")
    assert r.status == 422
    assert r.json["title"] == "Dados inválidos"
    assert r.json["detail"] == "sources vazio"
    r = api.get("/current?sources=,&limit=0")
    assert r.json["title"] == "Erro de validação"
    assert [e["loc"] for e in r.json["errors"]] == [["query", "limit"]]


def test_erros_de_query_dos_vigentes(api: Api) -> None:
    for query in (
        "view=nada",
        "with=drive",
        "signature=" + "x" * 129,
        "after=" + "x" * 4097,
    ):
        r = current(api, f"/sources/{FONTE}/current?{query}")
        assert r.status == 422, query
        assert r.json["title"] == "Erro de validação"


def test_nul_na_query_e_no_caminho(api: Api) -> None:
    r = current(api, f"/sources/{FONTE}/current?after=a%00b")
    assert r.status == 422
    assert r.json["title"] == "Dados inválidos"
    r = api.get("/sources/a%00b/plan")
    assert r.status == 422
    assert r.json["title"] == "Dados inválidos"
    r = api.get("/sources/a%00b/current?limit=0")
    assert r.json["title"] == "Erro de validação"


def test_leituras_exigem_so_chave_valida(api: Api) -> None:
    for path in (
        "/plan",
        f"/sources/{FONTE}/plan",
        f"/sources/{FONTE}/current",
        "/current?sources=a",
        "/orphans",
        "/versions/latest?source_id=a",
    ):
        assert api.get(path, key=None).status == 401, path
        assert api.get(path, key="qrk1.zzzzzzzz.x").status == 403, path


def test_leituras_nao_escrevem_com_cache_quente(
    api: Api, conn: sqlite3.Connection, db_path: str
) -> None:
    populate_many(conn)
    current(api)
    other = db.connect(db_path)
    try:
        before = other.execute("PRAGMA data_version").fetchone()[0]
        for _ in range(3):
            assert current(api).status == 200
            assert api.get(f"/sources/{FONTE}/plan").status == 200
        assert other.execute("PRAGMA data_version").fetchone()[0] == before
    finally:
        other.close()


def test_artefato_sem_linha_nao_quebra(api: Api, conn: sqlite3.Connection) -> None:
    with db.write(conn):
        seed_artifact(conn)
    assert api.post("/plan/lookup", {"paths": ["nada"]}).json == {
        "paths": {},
        "urls": {},
    }
