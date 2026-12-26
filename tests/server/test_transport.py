"""Transporte em processo e adaptador WSGI de loopback."""

from __future__ import annotations

import http.client
import io
import json
import socket
import sqlite3
import threading
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx2
import pytest
from quantilica.core.ledger_contract import Limits
from support.api import PROBLEM_BASE

from quantilica.runner import ledger
from quantilica.runner.ledger.clock import ManualClock
from quantilica.runner.ledger.dispatch import API_PREFIX, ExtraRoute, LedgerServer
from quantilica.runner.ledger.entry import Request, Response
from quantilica.runner.ledger.transport import (
    EmbeddedClient,
    InProcessTransport,
    open_embedded_client,
)
from quantilica.runner.ledger.wsgi import make_app, serve_loopback

ETAG = '"v1"'


def _fake_etag(conn: sqlite3.Connection, caller: Any, request: Request) -> Response:
    if request.header("If-None-Match") == ETAG:
        return Response(304, None, {"ETag": ETAG})
    return Response(200, {"ok": True}, {"ETag": ETAG})


EXTRA = (ExtraRoute("GET", "/fake-etag", _fake_etag),)


@pytest.fixture
def emb(tmp_path: Path, clock: ManualClock) -> EmbeddedClient:
    return open_embedded_client(
        str(tmp_path / "ledger.db"),
        tmp_path / "keys" / "local.key",
        clock=clock,
        collect=("fonte-a",),
        extra_routes=EXTRA,
    )


def _client(emb: EmbeddedClient) -> httpx2.Client:
    return httpx2.Client(
        base_url=emb.config.base_url + API_PREFIX,
        transport=emb.transport,
        headers={"Authorization": f"Bearer {emb.config.api_key}"},
    )


def _run_body() -> dict[str, str]:
    return {"run_uid": str(uuid.uuid4()), "fetcher": "f", "command": "c"}


@pytest.fixture
def loopback(emb: EmbeddedClient) -> Iterator[http.client.HTTPConnection]:
    httpd = serve_loopback(emb.server)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    conn = http.client.HTTPConnection("127.0.0.1", httpd.server_port, timeout=10)
    try:
        yield conn
    finally:
        conn.close()
        httpd.shutdown()
        httpd.server_close()
        thread.join(5)


def _wsgi(
    conn: http.client.HTTPConnection,
    method: str,
    path: str,
    key: str | None,
    body: Any = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    sent = dict(headers or {})
    if key:
        sent["Authorization"] = f"Bearer {key}"
    payload = json.dumps(body).encode() if body is not None else None
    if payload is not None:
        sent["Content-Type"] = "application/json"
    conn.request(method, API_PREFIX + path, body=payload, headers=sent)
    resp = conn.getresponse()
    data = resp.read()
    return resp.status, {k.title(): v for k, v in resp.getheaders()}, data


# --- transporte em processo ------------------------------------------------------


def test_embedded_client_shape(emb: EmbeddedClient) -> None:
    assert isinstance(emb.transport, InProcessTransport)
    assert emb.config.api_key.startswith("qrk1.")
    assert emb.config.api_key not in repr(emb.config)
    with pytest.raises(AttributeError):
        emb.config.api_key = "x"  # type: ignore[misc]


def test_headers_and_json_through_httpx(emb: EmbeddedClient) -> None:
    with _client(emb) as http:
        created = http.post("/runs", json=_run_body())
        assert created.status_code == 201
        assert created.headers["content-type"].startswith("application/json")
        assert created.json()["data"]["fetcher"] == "f"
        listing = http.get("/leases")
        assert listing.status_code == 200
        assert listing.json()["data"] == []


def test_problem_details_through_httpx(emb: EmbeddedClient) -> None:
    with httpx2.Client(
        base_url=emb.config.base_url + API_PREFIX, transport=emb.transport
    ) as http:
        resp = http.get("/leases")
    assert resp.status_code == 401
    assert resp.headers["content-type"] == "application/problem+json"
    assert resp.json()["type"] == PROBLEM_BASE + "unauthorized"


def test_unknown_route_and_method(emb: EmbeddedClient) -> None:
    with _client(emb) as http:
        assert http.get("/nada").status_code == 404
        resp = http.request("DELETE", "/runs")
    assert resp.status_code == 405
    assert "POST" in resp.headers["allow"]


def test_retry_after_on_503_in_process(tmp_path: Path, clock: ManualClock) -> None:
    emb = open_embedded_client(
        str(tmp_path / "l.db"),
        tmp_path / "k" / "key",
        clock=clock,
        busy_timeout_ms=200,
    )
    holder = sqlite3.connect(str(tmp_path / "l.db"), isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    try:
        with _client(emb) as http:
            resp = http.post("/runs", json=_run_body())
    finally:
        holder.execute("ROLLBACK")
        holder.close()
    assert resp.status_code == 503
    assert resp.headers["retry-after"] == "2"
    assert resp.json()["type"].endswith("service-unavailable")


def test_if_none_match_gives_304_with_fake_route(emb: EmbeddedClient) -> None:
    with _client(emb) as http:
        first = http.get("/fake-etag")
        assert first.status_code == 200
        assert first.headers["etag"] == ETAG
        second = http.get("/fake-etag", headers={"If-None-Match": ETAG})
    assert second.status_code == 304
    assert second.content == b""
    assert second.headers["etag"] == ETAG


def test_embedded_mode_never_creates_a_socket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Spy(socket.socket):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            raise AssertionError("o modo embutido não pode criar socket")

    monkeypatch.setattr(socket, "socket", Spy)
    emb = open_embedded_client(str(tmp_path / "l.db"), tmp_path / "k" / "key")
    with _client(emb) as http:
        assert http.post("/runs", json=_run_body()).status_code == 201
        assert http.get("/leases").status_code == 200


def test_key_is_reused_between_openings(tmp_path: Path) -> None:
    db_file, key_file = str(tmp_path / "l.db"), tmp_path / "k" / "key"
    first = open_embedded_client(db_file, key_file)
    second = open_embedded_client(db_file, key_file)
    assert first.config.api_key == second.config.api_key
    assert (key_file.stat().st_mode & 0o777) == 0o600


# --- WSGI ------------------------------------------------------------------------


def test_wsgi_matches_the_transport(
    emb: EmbeddedClient, loopback: http.client.HTTPConnection
) -> None:
    key = emb.config.api_key
    body = _run_body()
    with _client(emb) as http:
        direct = http.post("/runs", json=body)
    status, headers, data = _wsgi(loopback, "POST", "/runs", key, body)
    # O mesmo run_uid de novo: o reenvio devolve a mesma execução (200).
    assert (direct.status_code, status) == (201, 200)
    assert headers["Content-Type"] == direct.headers["content-type"]
    assert json.loads(data)["data"]["run_uid"] == direct.json()["data"]["run_uid"]
    # Sem credencial: o mesmo Problem Details nos dois caminhos.
    with httpx2.Client(
        base_url=emb.config.base_url + API_PREFIX, transport=emb.transport
    ) as bare:
        direct_401 = bare.get("/leases")
    status, headers, data = _wsgi(loopback, "GET", "/leases", None)
    assert status == direct_401.status_code == 401
    assert json.loads(data) == direct_401.json()
    assert headers["Content-Type"] == "application/problem+json"


def test_wsgi_query_and_path_decoding(
    emb: EmbeddedClient, loopback: http.client.HTTPConnection
) -> None:
    key = emb.config.api_key
    name = "ingest:stream:all"
    status, _, _ = _wsgi(
        loopback, "POST", "/leases", key, {"name": name, "holder": "h:1:t"}
    )
    assert status in (200, 201, 403)
    status, _, _ = _wsgi(loopback, "GET", "/leases?limit=abc", key)
    with _client(emb) as http:
        assert status == http.get("/leases", params={"limit": "abc"}).status_code


def test_wsgi_304_and_extra_route(
    emb: EmbeddedClient, loopback: http.client.HTTPConnection
) -> None:
    key = emb.config.api_key
    status, headers, _ = _wsgi(loopback, "GET", "/fake-etag", key)
    assert (status, headers["Etag"]) == (200, ETAG)
    status, headers, data = _wsgi(
        loopback, "GET", "/fake-etag", key, headers={"If-None-Match": ETAG}
    )
    assert status == 304
    assert data == b""
    assert headers["Etag"] == ETAG


def test_wsgi_retry_after_on_503(tmp_path: Path, clock: ManualClock) -> None:
    emb = open_embedded_client(
        str(tmp_path / "l.db"), tmp_path / "k" / "key", clock=clock, busy_timeout_ms=200
    )
    httpd = serve_loopback(emb.server)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    holder = sqlite3.connect(str(tmp_path / "l.db"), isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    conn = http.client.HTTPConnection("127.0.0.1", httpd.server_port, timeout=10)
    try:
        status, headers, data = _wsgi(
            conn, "POST", "/runs", emb.config.api_key, _run_body()
        )
    finally:
        holder.execute("ROLLBACK")
        holder.close()
        conn.close()
        httpd.shutdown()
        httpd.server_close()
        thread.join(5)
    assert status == 503
    assert headers["Retry-After"] == "2"
    assert json.loads(data)["type"].endswith("service-unavailable")


class _CountingStream(io.BytesIO):
    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self.read_bytes = 0

    def read(self, size: int | None = -1) -> bytes:
        chunk = super().read(size)
        self.read_bytes += len(chunk)
        return chunk


def _environ(stream: io.BytesIO, **extra: str) -> dict[str, Any]:
    environ: dict[str, Any] = {
        "REQUEST_METHOD": "POST",
        "SCRIPT_NAME": "",
        "PATH_INFO": API_PREFIX + "/runs",
        "QUERY_STRING": "",
        "wsgi.input": stream,
    }
    environ.update(extra)
    return environ


def _call(app: Any, environ: dict[str, Any]) -> tuple[str, dict[str, str], bytes]:
    seen: dict[str, Any] = {}

    def start(status: str, headers: list[tuple[str, str]]) -> None:
        seen["status"], seen["headers"] = status, dict(headers)

    payload = b"".join(app(environ, start))
    return seen["status"], seen["headers"], payload


def test_oversize_body_is_rejected_before_reading(
    tmp_path: Path, clock: ManualClock
) -> None:
    server = LedgerServer(
        str(tmp_path / "l.db"), clock=clock, limits=Limits(batch_max_payload_bytes=1000)
    )
    app = make_app(server)
    stream = _CountingStream(b"x" * 50_000)
    status, headers, payload = _call(app, _environ(stream, CONTENT_LENGTH="50000"))
    assert status.startswith("413")
    assert stream.read_bytes == 0
    assert headers["Content-Type"] == "application/problem+json"
    assert json.loads(payload)["type"].endswith("payload-too-large")
    assert headers["Content-Length"] == str(len(payload))


def test_transfer_encoding_without_length_is_411_without_reading(
    tmp_path: Path, clock: ManualClock
) -> None:
    server = LedgerServer(
        str(tmp_path / "l.db"), clock=clock, limits=Limits(batch_max_payload_bytes=1000)
    )
    stream = _CountingStream(b"x" * 50_000)
    status, _, payload = _call(
        make_app(server), _environ(stream, HTTP_TRANSFER_ENCODING="chunked")
    )
    assert status.startswith("411")
    assert stream.read_bytes == 0
    assert json.loads(payload)["status"] == 411


def test_non_numeric_content_length_is_400_without_reading(
    tmp_path: Path, clock: ManualClock
) -> None:
    server = LedgerServer(str(tmp_path / "l.db"), clock=clock)
    for value in ("abc", "-5", "1e3", "\u0663"):
        stream = _CountingStream(b"x" * 100)
        status, _, payload = _call(
            make_app(server), _environ(stream, CONTENT_LENGTH=value)
        )
        assert status.startswith("400"), value
        assert stream.read_bytes == 0
        assert json.loads(payload)["type"].endswith("bad-request")


def _raw_exchange(port: int, request: bytes, *, close_write: bool = False) -> bytes:
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(request)
        if close_write:
            sock.shutdown(socket.SHUT_WR)
        data = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except TimeoutError:
                break
            if not chunk:
                break
            data += chunk
        return data


@pytest.fixture
def raw_loopback(tmp_path: Path, clock: ManualClock) -> Iterator[int]:
    server = LedgerServer(str(tmp_path / "l.db"), clock=clock)
    httpd = serve_loopback(server)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield httpd.server_port
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(5)


def test_chunked_over_the_network_answers_411_at_once(raw_loopback: int) -> None:
    request = (
        b"POST " + API_PREFIX.encode() + b"/runs HTTP/1.1\r\nHost: x\r\n"
        b"Transfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n"
    )
    # Sem fechar a escrita: a resposta tem de vir sem esperar o fim do corpo.
    with socket.create_connection(("127.0.0.1", raw_loopback), timeout=3) as sock:
        sock.sendall(request)
        assert sock.recv(4096).startswith(b"HTTP/1.0 411")


def test_stalled_client_is_dropped_by_the_socket_timeout(
    raw_loopback: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    from quantilica.runner.ledger import wsgi

    monkeypatch.setattr(wsgi._QuietHandler, "timeout", 0.3)
    with socket.create_connection(("127.0.0.1", raw_loopback), timeout=5) as sock:
        sock.sendall(b"POST /api/v2/admin/ingest/runs HTTP/1.1\r\nHost: x\r\n")
        # Cabeçalho incompleto: o servidor desiste e fecha a conexão.
        assert sock.recv(4096) == b""


def test_oversize_over_the_network(tmp_path: Path, clock: ManualClock) -> None:
    server = LedgerServer(
        str(tmp_path / "l.db"), clock=clock, limits=Limits(batch_max_payload_bytes=1000)
    )
    httpd = serve_loopback(server)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    conn = http.client.HTTPConnection("127.0.0.1", httpd.server_port, timeout=10)
    try:
        conn.putrequest("POST", API_PREFIX + "/runs")
        conn.putheader("Content-Length", "5000000")
        conn.endheaders()  # o corpo nunca é enviado
        resp = conn.getresponse()
        assert resp.status == 413
        resp.read()
    finally:
        conn.close()
        httpd.shutdown()
        httpd.server_close()
        thread.join(5)


def test_serve_loopback_refuses_other_addresses(emb: EmbeddedClient) -> None:
    for host in ("0.0.0.0", "192.0.2.10", "::", "ledger.example"):
        with pytest.raises(ValueError, match="loopback"):
            serve_loopback(emb.server, host)


def test_serve_loopback_accepts_loopback_and_allow_network(
    emb: EmbeddedClient,
) -> None:
    for host in ("127.0.0.1", "localhost"):
        httpd = serve_loopback(emb.server, host)
        assert httpd.server_port > 0
        httpd.server_close()
    wide = serve_loopback(emb.server, "0.0.0.0", allow_network=True)
    assert wide.server_port > 0
    wide.server_close()


# --- API pública -----------------------------------------------------------------


def test_public_api_is_lazy_and_complete() -> None:
    for name in ledger.__all__:
        assert getattr(ledger, name) is not None
    with pytest.raises(AttributeError):
        ledger.nada  # noqa: B018
