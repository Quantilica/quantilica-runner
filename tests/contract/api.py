"""Cliente mínimo da suíte de contrato: HTTP puro sobre ``httpx2``.

Não importa o servidor, o pacote de coleta nem SQLAlchemy: o alvo embutido entra
como ``transport`` do ``httpx2.Client`` e o alvo por URL é só uma URL. Cada chamada
fica registrada em ``Api.log`` para a comparação entre alvos (``normalize.py``).
"""

from __future__ import annotations

import json
import os
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import httpx2

API_PREFIX = "/api/v2/admin/ingest"
PROBLEM_BASE = "https://docs.quantilica.com/problems/"
PROBLEM_MEDIA_TYPE = "application/problem+json"

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})


class RemoteTargetRefused(RuntimeError):
    """A URL do alvo não é loopback e a suíte grava no servidor."""


def check_loopback(url: str, env: Mapping[str, str] | None = None) -> None:
    """Recusa URL fora de loopback, salvo ``QUANTILICA_CONTRACT_ALLOW_REMOTE=1``."""
    env = os.environ if env is None else env
    host = (urllib.parse.urlsplit(url).hostname or "").lower()
    if host in LOOPBACK_HOSTS or env.get("QUANTILICA_CONTRACT_ALLOW_REMOTE") == "1":
        return
    raise RemoteTargetRefused(
        f"A URL do alvo ({host or url!r}) não é loopback (127.0.0.1, ::1, "
        "localhost). A suíte de contrato grava no servidor (lote, concessões, "
        "exclusões); para rodar contra um servidor remoto de propósito, defina "
        "QUANTILICA_CONTRACT_ALLOW_REMOTE=1."
    )


@dataclass
class Resp:
    """Resposta: status, cabeçalhos (sem diferenciar maiúsculas) e corpo."""

    status: int
    headers: httpx2.Headers
    raw: bytes

    @property
    def json(self) -> Any:
        return json.loads(self.raw)

    @property
    def problem_type(self) -> str:
        assert self.headers["Content-Type"] == PROBLEM_MEDIA_TYPE
        kind = self.json["type"]
        assert kind.startswith(PROBLEM_BASE)
        return kind.removeprefix(PROBLEM_BASE)


@dataclass
class Exchange:
    """Um pedido e a sua resposta, como a comparação entre alvos os lê."""

    method: str
    target: str
    response: Resp


@dataclass
class Api:
    """Cliente do ledger: uma chave, um ``httpx2.Client`` e o registro das trocas."""

    client: httpx2.Client
    key: str
    log: list[Exchange] = field(default_factory=list)

    def call(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        key: str | None = "",
        headers: Mapping[str, str] | None = None,
        raw: bytes | None = None,
        prefix: str = API_PREFIX,
        record: bool = True,
    ) -> Resp:
        """``key=""`` usa a chave do alvo, ``key=None`` não envia credencial.

        ``record=False`` deixa a troca fora da comparação entre alvos: serve às
        listagens globais (exclusões, concessões), que no portal reaproveitado
        trazem o estado de outros testes.
        """
        sent = dict(headers or {})
        token = self.key if key == "" else key
        if token is not None:
            sent["Authorization"] = f"Bearer {token}"
        payload = raw if raw is not None else b""
        if raw is None and body is not None:
            payload = json.dumps(body).encode()
        if payload:
            sent.setdefault("Content-Type", "application/json")
        target = prefix + path
        reply = self.client.request(method, target, headers=sent, content=payload)
        resp = Resp(reply.status_code, reply.headers, reply.content)
        if record:
            self.log.append(Exchange(method, target, resp))
        return resp

    def get(self, path: str, **kw: Any) -> Resp:
        return self.call("GET", path, **kw)

    def post(self, path: str, body: Any = None, **kw: Any) -> Resp:
        return self.call("POST", path, body, **kw)

    def put(self, path: str, body: Any = None, **kw: Any) -> Resp:
        return self.call("PUT", path, body, **kw)

    def patch(self, path: str, body: Any = None, **kw: Any) -> Resp:
        return self.call("PATCH", path, body, **kw)

    def delete(self, path: str, **kw: Any) -> Resp:
        return self.call("DELETE", path, **kw)
