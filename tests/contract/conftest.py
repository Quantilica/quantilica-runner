"""Alvos da suíte de contrato: servidor embutido, URL de um portal ou os dois.

* ``embedded``: um servidor novo por teste (arquivo em ``tmp_path``, chave criada na
  hora, relógio real, transporte em processo).
* ``url``: ``QUANTILICA_CONTRACT_URL`` e ``QUANTILICA_CONTRACT_KEY`` (aceita também
  ``QUANTILICA_TEST_PORTAL_URL`` e ``_KEY``). Recusa URL fora de loopback.
* ``both``: cada teste roda nos dois alvos e os registros normalizados das trocas
  precisam ser iguais (``normalize.py``).

Cada teste usa fontes de nome aleatório, de modo que o servidor externo pode ser
reaproveitado entre testes e entre rodadas.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx2
import pytest

from .api import Api, RemoteTargetRefused, check_loopback
from .normalize import normalize

#: Registros por teste e alvo, para o alvo ``both`` (``{teste: {alvo: registros}}``).
_RECORDS: dict[str, dict[str, list[dict[str, Any]]]] = {}

_BASE_URL = "http://ledger.invalid"


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    if "target" in metafunc.fixturenames:
        chosen = metafunc.config.getoption("--contract-target")
        targets = ["embedded", "url"] if chosen == "both" else [chosen]
        metafunc.parametrize("target", targets)


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if "/contract/" in item.nodeid.replace("\\", "/") or item.nodeid.startswith(
            "contract/"
        ):
            item.add_marker(pytest.mark.contract)


def _url_settings() -> tuple[str, str] | None:
    url = os.environ.get("QUANTILICA_CONTRACT_URL") or os.environ.get(
        "QUANTILICA_TEST_PORTAL_URL", ""
    )
    key = os.environ.get("QUANTILICA_CONTRACT_KEY") or os.environ.get(
        "QUANTILICA_TEST_PORTAL_KEY", ""
    )
    return (url, key) if url and key else None


@pytest.fixture(scope="session")
def url_target() -> tuple[str, str]:
    settings = _url_settings()
    if settings is None:
        pytest.skip("alvo por URL não configurado")
    try:
        check_loopback(settings[0])
    except RemoteTargetRefused as exc:
        pytest.fail(str(exc), pytrace=False)
    return settings


@pytest.fixture
def names() -> list[str]:
    """Quatro nomes de fonte aleatórios; a chave do alvo coleta todos.

    Em ordem alfabética: os vigentes saem ordenados por caminho, e o caminho começa
    pela fonte, de modo que a ordem dos resultados não dependa do sorteio.
    """
    return sorted(f"t{uuid.uuid4().hex[:10]}" for _ in range(4))


@pytest.fixture
def source(names: list[str]) -> str:
    return names[0]


@pytest.fixture
def other(names: list[str]) -> str:
    return names[1]


@pytest.fixture
def api(
    request: pytest.FixtureRequest, target: str, names: list[str], tmp_path: Path
) -> Iterator[Api]:
    if target == "url" and request.node.get_closest_marker("embedded_only"):
        pytest.skip("servidor externo não permite semear nem tem chaves de host")
    transport = None
    if target == "embedded":
        from quantilica.runner.ledger import open_embedded_client

        emb = open_embedded_client(
            tmp_path / "ledger.db", tmp_path / "chave", collect=names
        )
        key, base_url, transport = emb.config.api_key, _BASE_URL, emb.transport
    else:
        base_url, key = request.getfixturevalue("url_target")
    with httpx2.Client(
        base_url=base_url, transport=transport, timeout=60.0, follow_redirects=False
    ) as client:
        handle = Api(client, key)
        yield handle
    _compare(request, target, names, handle)


def _compare(
    request: pytest.FixtureRequest, target: str, names: list[str], api: Api
) -> None:
    """Guarda o registro e, no segundo alvo de um teste, exige igualdade exata."""
    node = request.node
    params = {k: v for k, v in node.callspec.params.items() if k != "target"}
    key = f"{node.path}::{node.originalname}::{sorted(params.items(), key=repr)!r}"
    records = _RECORDS.setdefault(key, {})
    records[target] = normalize(api.log, names)
    if len(records) < 2 or node.get_closest_marker("known_divergence"):
        return
    embedded, remote = records["embedded"], records["url"]
    assert len(embedded) == len(remote), (
        f"número de pedidos diferente: embutido {len(embedded)}, portal {len(remote)}"
    )
    for number, (mine, theirs) in enumerate(zip(embedded, remote, strict=True)):
        assert mine == theirs, (
            f"divergência no pedido {number} ({mine['request']}):\n"
            f"  embutido: {mine}\n  portal:   {theirs}"
        )
