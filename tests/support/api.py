"""Cliente mínimo de teste: chama ``LedgerServer.handle`` e decodifica o JSON."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from quantilica.runner.ledger.dispatch import API_PREFIX, LedgerServer

CONTENT_JSON = "application/json"
PROBLEM_BASE = "https://docs.quantilica.com/problems/"


@dataclass
class Resp:
    status: int
    headers: dict[str, str]
    raw: bytes

    @property
    def json(self) -> Any:
        return json.loads(self.raw)

    @property
    def problem_type(self) -> str:
        assert self.headers["Content-Type"] == "application/problem+json"
        body = self.json
        assert body["type"].startswith(PROBLEM_BASE)
        return body["type"].removeprefix(PROBLEM_BASE)


class Api:
    def __init__(self, server: LedgerServer, key: str) -> None:
        self.server = server
        self.key = key

    def call(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        key: str | None = "",
        headers: dict[str, str] | None = None,
        raw: bytes | None = None,
        prefix: str = API_PREFIX,
    ) -> Resp:
        sent = dict(headers or {})
        token = self.key if key == "" else key
        if token is not None:
            sent["Authorization"] = f"Bearer {token}"
        payload = raw if raw is not None else b""
        if raw is None and body is not None:
            payload = json.dumps(body).encode()
        status, out, content = self.server.handle(method, prefix + path, sent, payload)
        return Resp(status, out, content)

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
