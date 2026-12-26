"""Gera ``tests/fixtures/retrato-sintetico/`` a partir de um portal efêmero.

Script manual, fora da corrida do pytest. O gabarito do teste de igualdade **não** sai
do servidor embutido nem do core (seria tautologia): o histórico sintético vai ao
portal por ``POST batch`` e a pasta é a captura, só com ``GET``, no formato cru que
``support/retrato.py`` lê.

Uso (``--portal-ci`` aponta para uma pasta que tenha ``tests/portal_efemero.py``, o
sobe-e-derruba do portal descartável; sem ele, vale um portal de loopback já no ar
em ``QUANTILICA_TEST_PORTAL_URL`` e ``QUANTILICA_TEST_PORTAL_KEY``)::

    uv run python tests/support/make_golden.py --portal-ci <pasta> [--out <pasta>]

O histórico é inventado: nomes de arquivo e conteúdos fictícios, em quatro fontes
(``alfa`` comum, ``antt`` de seleção própria, ``comex`` e ``comexstat`` com caminho em
comum), com ``use_previous``, exclusão por conteúdo e por caminho, reobservação,
versão sem verificação, exceções do lake e datas com e sem fração de segundo.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import sys
import urllib.parse
import uuid
from pathlib import Path
from typing import Any

import httpx2
from quantilica.core.ledger_contract import versioned_path

PREFIX = "/api/v2/admin/ingest"
DEFAULT_OUT = Path(__file__).resolve().parent.parent / "fixtures" / "retrato-sintetico"
SOURCES = ("alfa", "antt", "comex", "comexstat")
PAGE = 3  # páginas pequenas: a captura precisa exercitar a paginação
_NAMESPACE = uuid.UUID("0b8c1d0e-3a52-4f53-9a8b-6f1c2d3e4f50")


def sha(text: str) -> str:
    return hashlib.sha256(f"sintetico:{text}".encode()).hexdigest()


def _item(
    source: str,
    path: str,
    content: str,
    when: str,
    *,
    verified: bool = True,
    dataset: str = "dados",
    size: int | None = None,
    url: bool = True,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        # determinístico: reexecutar o script não troca nada além do que o portal sorteia
        "event_id": str(uuid.uuid5(_NAMESPACE, f"{source}|{path}|{content}|{when}")),
        "observed_at": when,
        "source_id": source,
        "dataset_id": dataset,
        "original_path": path,
        "sha256": sha(content),
        "size_bytes": size if size is not None else 100 + len(content) * 7,
    }
    if url:
        body["url"] = f"https://exemplo.invalid/{path}"
    if verified:
        body["verified"] = True
        body["gdrive_path"] = path
    return body


def history() -> list[dict[str, Any]]:
    a = "alfa/dados"
    items = [
        # três versões; a última vence
        _item("alfa", f"{a}/serie.csv", "serie-1", "2026-05-01T10:00:00Z"),
        _item("alfa", f"{a}/serie.csv", "serie-2", "2026-05-02T10:00:00.250000Z"),
        _item("alfa", f"{a}/serie.csv", "serie-3", "2026-05-03T10:00:00Z"),
        # acento e maiúscula
        _item("alfa", f"{a}/Série 2020.csv", "acento-1", "2026-05-01T11:00:00Z"),
        _item("alfa", f"{a}/Série 2020.csv", "acento-2", "2026-05-04T11:00:00.5Z"),
        _item(
            "alfa",
            f"{a}/ÍNDICE.csv",
            "indice-1",
            "2026-05-01T12:00:00Z",
            dataset="outro",
        ),
        # exclusão por conteúdo sem e com use_previous
        _item("alfa", f"{a}/excl_sha.csv", "es-1", "2026-05-01T13:00:00Z"),
        _item("alfa", f"{a}/excl_sha.csv", "es-2", "2026-05-02T13:00:00Z"),
        _item("alfa", f"{a}/excl_prev.csv", "ep-1", "2026-05-01T14:00:00Z"),
        _item("alfa", f"{a}/excl_prev.csv", "ep-2", "2026-05-02T14:00:00Z"),
        # exclusão por caminho
        _item("alfa", f"{a}/excl_path.csv", "xp-1", "2026-05-01T15:00:00Z"),
        _item("alfa", f"{a}/excl_path.csv", "xp-2", "2026-05-02T15:00:00Z"),
        # sem verificação e sem url
        _item(
            "alfa", f"{a}/sem_verif.csv", "sv-1", "2026-05-01T16:00:00Z", verified=False
        ),
        _item("alfa", f"{a}/sem_url.csv", "su-1", "2026-05-01T16:30:00Z", url=False),
        # reobservação do mesmo par, depois
        _item("alfa", f"{a}/serie.csv", "serie-3", "2026-05-06T10:00:00Z"),
        # fonte de seleção própria: mesma pasta, vários arquivos
        _item("antt", "antt/dados/a.csv", "antt-a1", "2026-05-01T08:00:00Z"),
        _item("antt", "antt/dados/b.csv", "antt-b1", "2026-05-02T08:00:00Z"),
        _item("antt", "antt/dados/a.csv", "antt-a2", "2026-05-03T08:00:00Z"),
        _item("antt", "antt/dados/c.csv", "antt-c1", "2026-05-01T09:00:00Z"),
        _item("antt", "antt/dados/c.csv", "antt-c2", "2026-05-04T09:00:00Z"),
        # duas fontes dividem o caminho
        _item("comex", "comex/dados/ncm.csv", "ncm-1", "2026-05-01T07:00:00Z"),
        _item("comexstat", "comex/dados/ncm.csv", "ncm-2", "2026-05-02T07:00:00Z"),
        _item("comex", "comex/dados/ncm.csv", "ncm-3", "2026-05-03T07:00:00Z"),
        _item("comex", "comex/dados/pais.csv", "pais-1", "2026-05-01T07:30:00Z"),
        _item("comexstat", "comex/dados/pais.csv", "pais-1", "2026-05-02T07:30:00Z"),
        _item("comexstat", "comex/dados/uf.csv", "uf-1", "2026-05-02T07:45:00Z"),
    ]
    owner: dict[str, str] = {}  # o primeiro conteúdo verificado de um caminho o ocupa
    for item in items:
        if item.get("verified"):
            path = item["original_path"]
            if owner.setdefault(path, item["sha256"]) != item["sha256"]:
                item["gdrive_path"] = versioned_path(path, item["sha256"])
    return items


class Capture:
    def __init__(self, client: httpx2.Client, out: Path) -> None:
        self.client, self.out = client, out

    def get(self, route: str) -> Any:
        resp = self.client.get(f"{PREFIX}{route}")
        resp.raise_for_status()
        return resp.json()

    def write(self, path: Path, body: Any) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(body, indent=1, ensure_ascii=False, sort_keys=True))

    def listing(self, folder: Path, prefix: str, route: str) -> None:
        """Páginas de vigentes, com ``signature=`` depois da primeira."""
        after, signature, number = None, None, 1
        while True:
            query = f"limit={PAGE}"
            if after is not None:
                query += (
                    f"&after={urllib.parse.quote(after, safe='')}&signature={signature}"
                )
            body = self.get(f"{route}{'&' if '?' in route else '?'}{query}")
            self.write(folder / f"{prefix}-p{number}.json", body)
            signature, after = body["signature"], body["meta"]["next_after"]
            number += 1
            if after is None:
                return

    def source(self, source: str) -> None:
        folder = self.out / source
        self.write(folder / "plano-antes.json", self.get(f"/sources/{source}/plan"))
        lines, after = [], None
        while True:
            query = f"limit={PAGE}"
            if after is not None:
                query += f"&after={urllib.parse.quote(after, safe='')}"
            page = self.get(f"/sources/{source}/paths?{query}")
            lines.append(json.dumps(page, ensure_ascii=False, sort_keys=True))
            after = page["next"]
            if after is None:
                break
        (folder / "paginas-paths.jsonl").write_text("\n".join(lines) + "\n")
        self.listing(folder, "vigentes", f"/sources/{source}/current")
        self.listing(folder, "excluidas", f"/sources/{source}/current?view=excluded")
        self.write(folder / "plano-depois.json", self.get(f"/sources/{source}/plan"))

    def policy(self) -> None:
        offset, number = 0, 1
        while True:
            body = self.get(f"/exclusions?limit=10&offset={offset}")
            self.write(self.out / f"exclusoes-p{number}.json", body)
            offset += 10
            number += 1
            if offset >= body["meta"]["total"]:
                break
        self.write(
            self.out / "excecoes.json", self.get("/exceptions?include_expired=true")
        )

    def pair(self, names: tuple[str, str]) -> None:
        folder = self.out / "pares" / ",".join(names)
        joined = ",".join(names)
        self.write(folder / "plano.json", self.get(f"/plan?sources={joined}"))
        self.listing(folder, "vigentes", f"/current?sources={joined}")


def seed(client: httpx2.Client) -> None:
    """Manda o histórico e a política ao portal (só em portal efêmero e vazio)."""

    def send(method: str, route: str, body: Any) -> None:
        resp = client.request(method, f"{PREFIX}{route}", json=body)
        if resp.status_code >= 300:
            raise SystemExit(f"{method} {route}: {resp.status_code} {resp.text[:300]}")

    items = history()
    for item in items:
        send("POST", "/batch", {"items": [item]})
    by = {(i["original_path"], i["sha256"]): i for i in items}

    def digest(path: str, content: str) -> tuple[str, str]:
        assert (path, sha(content)) in by, (path, content)
        return path, sha(content)

    send("PUT", f"/exclusions/sha/{digest('alfa/dados/excl_sha.csv', 'es-2')[1]}",
         {"reason": "conteúdo sintético ruim", "note": "sem retorno"})  # fmt: skip
    send("PUT", f"/exclusions/sha/{digest('alfa/dados/excl_prev.csv', 'ep-2')[1]}",
         {"reason": "ruim, usar o anterior", "use_previous": True})  # fmt: skip
    send("PUT", f"/exclusions/sha/{sha('conteudo-que-nunca-entrou')}",
         {"reason": "sha sem versão"})  # fmt: skip
    path, content = digest("alfa/dados/excl_path.csv", "xp-2")
    send("PUT", "/exclusions/path",
         {"original_path": path, "sha256": content, "reason": "só neste caminho",
          "note": "n"})  # fmt: skip
    send("POST", "/exceptions",
         {"path": "alfa/dados/serie.csv", "motivo": "conferido", "criado_por": "sintetico"})  # fmt: skip
    send("POST", "/exceptions",
         {"path": "antt/dados/a.csv", "motivo": "temporária", "criado_por": "sintetico",
          "expira_em": "2999-12-31"})  # fmt: skip
    send("POST", "/exceptions",
         {"path": "comex/dados/pais.csv", "source_id": "comex", "motivo": "vencida",
          "criado_por": "sintetico", "expira_em": "2026-01-02"})  # fmt: skip


def run(client: httpx2.Client, out: Path) -> None:
    seed(client)
    out.mkdir(parents=True, exist_ok=True)
    capture = Capture(client, out)
    for source in SOURCES:
        capture.source(source)
    capture.policy()
    capture.pair(("comex", "comexstat"))


def _open_portal(portal_ci: str | None):  # noqa: ANN202
    if portal_ci is None:
        url = os.environ.get("QUANTILICA_TEST_PORTAL_URL")
        key = os.environ.get("QUANTILICA_TEST_PORTAL_KEY")
        if not (url and key):
            raise SystemExit("informe --portal-ci ou QUANTILICA_TEST_PORTAL_URL e _KEY")
        raise SystemExit(
            "um portal já no ar não é vazio garantido: use --portal-ci (o portal efêmero)"
        )
    module_path = Path(portal_ci) / "tests" / "portal_efemero.py"
    spec = importlib.util.spec_from_file_location("portal_efemero", module_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["portal_efemero"] = module
    spec.loader.exec_module(module)
    return module.subir_portal_efemero()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--portal-ci", help="pasta com tests/portal_efemero.py")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()
    with _open_portal(args.portal_ci) as portal:
        headers = {"Authorization": f"Bearer {portal.key}", "X-Actor": "make-golden"}
        with httpx2.Client(
            base_url=portal.url, headers=headers, timeout=60.0
        ) as client:
            run(client, args.out)
    print(f"retrato sintético gravado em {args.out}")


if __name__ == "__main__":
    main()
