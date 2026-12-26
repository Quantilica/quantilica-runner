"""Adaptador WSGI de loopback para ``LedgerServer.handle``, só biblioteca padrão.

``LedgerServer.handle`` é a única entrada do servidor; este arquivo só traduz o
ambiente WSGI para ela e a resposta de volta. O corpo grande demais é recusado
com 413 antes de ser lido, e ``Transfer-Encoding`` sem ``Content-Length`` com 411.
Por padrão o serviço só aceita endereço de loopback.
"""

from __future__ import annotations

import ipaddress
import socket
import sys
from collections.abc import Callable, Iterable
from http import HTTPStatus
from socketserver import ThreadingMixIn
from typing import Any
from urllib.parse import quote
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer

from .dispatch import LedgerServer
from .entry import payload_too_large
from .errors import LedgerProblem

WsgiApp = Callable[[dict[str, Any], Callable[..., Any]], Iterable[bytes]]

_BODYLESS = {204, 304}
#: Cabeçalhos que o WSGI não prefixa com ``HTTP_``.
_PLAIN_HEADERS = {"CONTENT_TYPE": "Content-Type", "CONTENT_LENGTH": "Content-Length"}


def _headers(environ: dict[str, Any]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for key, value in environ.items():
        if key in _PLAIN_HEADERS and value != "":
            headers[_PLAIN_HEADERS[key]] = str(value)
        elif key.startswith("HTTP_"):
            name = "-".join(part.capitalize() for part in key[5:].split("_"))
            headers[name] = str(value)
    return headers


def _target(environ: dict[str, Any]) -> str:
    # O ``wsgiref`` entrega ``PATH_INFO`` já decodificado em latin-1; recodificar
    # devolve o caminho original, que o ``handle`` decodifica uma vez só.
    path = environ.get("SCRIPT_NAME", "") + environ.get("PATH_INFO", "")
    target = quote(path.encode("latin-1", "replace"), safe="/")
    query = environ.get("QUERY_STRING", "")
    return f"{target}?{query}" if query else target


def _read_body(environ: dict[str, Any], limit: int) -> bytes | LedgerProblem:
    """O corpo, ou o problema que recusa o pedido sem ler além do necessário.

    O ``wsgiref`` não decodifica ``chunked`` nem sabe onde o corpo termina sem
    ``Content-Length``; ler assim prenderia a thread. Sem o cabeçalho, o corpo é
    vazio, e ``Transfer-Encoding`` sem ele é 411.
    """
    raw = (environ.get("CONTENT_LENGTH") or "").strip()
    stream = environ["wsgi.input"]
    if not raw:
        if environ.get("HTTP_TRANSFER_ENCODING"):
            return LedgerProblem(
                411,
                type="client-error",
                title="Erro",
                detail="Envie o corpo com Content-Length; Transfer-Encoding "
                "não é aceito.",
            )
        return b""
    if not (raw.isascii() and raw.isdigit()):
        return LedgerProblem(
            400,
            type="bad-request",
            title="Requisição inválida",
            detail="Content-Length inválido.",
        )
    length = int(raw)
    if length > limit:
        return payload_too_large(limit, "o pedido")
    return stream.read(length) if length else b""


def make_app(server: LedgerServer) -> WsgiApp:
    """Aplicação WSGI que repassa cada pedido a ``server.handle``."""

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
        target = _target(environ)
        body = _read_body(environ, server.max_body_bytes)
        if isinstance(body, LedgerProblem):
            status, headers, payload = server.reject(body, target)
        else:
            status, headers, payload = server.handle(
                environ["REQUEST_METHOD"], target, _headers(environ), body
            )
        if status in _BODYLESS:
            payload = b""
        headers["Content-Length"] = str(len(payload))
        phrase = HTTPStatus(status).phrase if status in HTTPStatus else "Status"
        start_response(f"{status} {phrase}", list(headers.items()))
        return [payload]

    return app


def is_loopback(host: str) -> bool:
    """``True`` se ``host`` é endereço de loopback (ou ``localhost``)."""
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


#: Espera máxima por dados de um cliente parado; sem isso cada um prende uma thread.
SOCKET_TIMEOUT_S = 30.0


class _QuietHandler(WSGIRequestHandler):
    timeout = SOCKET_TIMEOUT_S

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        """Sem registro de acesso: o alvo pode trazer nomes de fonte e de caminho."""


class _Server(ThreadingMixIn, WSGIServer):
    daemon_threads = True


class _Server6(_Server):
    address_family = socket.AF_INET6


def serve_loopback(
    server: LedgerServer,
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    allow_network: bool = False,
) -> WSGIServer:
    """Cria o serviço HTTP (um tópico por pedido) ainda sem atender.

    Quem chama roda ``serve_forever()`` (e ``shutdown()``); a porta escolhida está em
    ``server_port``. Endereço fora de loopback é recusado sem ``allow_network=True``.
    """
    if not allow_network and not is_loopback(host):
        raise ValueError(
            f"Recusado: {host!r} não é endereço de loopback. "
            "Passe allow_network=True para atender fora da máquina."
        )
    cls = _Server6 if ":" in host else _Server
    httpd = cls((host, port), _QuietHandler)
    httpd.set_app(make_app(server))
    return httpd


def main(argv: list[str] | None = None) -> int:  # pragma: no cover - uso manual
    """Ponto de entrada: ``python -m quantilica.runner.ledger.wsgi BANCO [PORTA]``."""
    args = sys.argv[1:] if argv is None else argv
    if not args:
        print("uso: wsgi BANCO [PORTA]", file=sys.stderr)
        return 2
    httpd = serve_loopback(
        LedgerServer(args[0]), port=int(args[1]) if len(args) > 1 else 0
    )
    print(f"Atendendo em http://127.0.0.1:{httpd.server_port}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
