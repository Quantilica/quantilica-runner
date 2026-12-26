"""Transporte em processo: o servidor do ledger atrás de um ``httpx2.MockTransport``.

É o único módulo que importa ``httpx2``. O cliente HTTP chama ``LedgerServer.handle``
direto, sem abrir porta nem criar ``socket``: o texto da chave só existe no arquivo
e na memória do processo que monta o transporte.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import httpx2
from quantilica.core.ledger_contract import DEFAULT_LIMITS, Limits

from . import db
from .clock import Clock
from .dispatch import ExtraRoute, LedgerServer
from .keys import HostKeys, ensure_local_key

#: Endereço fictício: o transporte em processo ignora o host.
EMBEDDED_BASE_URL = "http://ledger.invalid"

#: Nome da chave do host único no banco.
LOCAL_KEY_NAME = "embedded"


class InProcessTransport(httpx2.MockTransport):
    """``httpx2`` transport que entrega cada pedido a ``LedgerServer.handle``."""

    def __init__(self, server: LedgerServer) -> None:
        self.server = server
        super().__init__(self._handle)

    def _handle(self, request: httpx2.Request) -> httpx2.Response:
        status, headers, body = self.server.handle(
            request.method,
            request.url.raw_path.decode("ascii"),
            dict(request.headers),
            request.read(),
        )
        # 204 e 304 não levam corpo; o servidor devolve ``b""`` nesses casos.
        return httpx2.Response(status, headers=headers, content=body)


@dataclass(frozen=True)
class EmbeddedConfig:
    """Configuração do cliente, com os mesmos campos que o ``LedgerClient`` lê.

    É uma ``dataclass`` congelada para que ``dataclasses.replace`` funcione, como na
    configuração do cliente de coleta. O runner não importa o pacote de coleta.
    """

    base_url: str
    api_key: str
    actor: str = "runner@embedded"
    timeout: float = 30.0
    connect_timeout: float = 5.0
    retries: int = 4
    backoff: float = 1.0
    backoff_max: float = 30.0
    retry_after_max: float = 60.0

    def __repr__(self) -> str:
        return f"EmbeddedConfig(base_url={self.base_url!r}, actor={self.actor!r})"


@dataclass(frozen=True)
class EmbeddedClient:
    """O que um cliente HTTP precisa para falar com o servidor embutido.

    Uso: ``LedgerClient(emb.config, transport=emb.transport)``.
    """

    config: EmbeddedConfig
    transport: InProcessTransport

    @property
    def server(self) -> LedgerServer:
        """O servidor por trás do transporte."""
        return self.transport.server


def open_embedded_client(
    db_path: str | Path,
    key_file: str | Path,
    *,
    clock: Clock | None = None,
    collect: Iterable[str] = (),
    convert: Iterable[str] = (),
    policy: bool = True,
    limits: Limits = DEFAULT_LIMITS,
    busy_timeout_ms: int = db.DEFAULT_BUSY_TIMEOUT_MS,
    extra_routes: Iterable[ExtraRoute] = (),
) -> EmbeddedClient:
    """Abre (ou cria) o ledger e devolve o cliente do host único.

    Garante o banco no esquema atual, a chave local (arquivo ``0600`` e linha no
    banco) e monta o transporte em processo. Nenhuma porta é aberta.
    """
    path = str(db_path)
    server = LedgerServer(
        path,
        clock=clock,
        limits=limits,
        busy_timeout_ms=busy_timeout_ms,
        extra_routes=extra_routes,
    )
    secret = ensure_local_key(
        HostKeys(path, clock=server.clock),
        key_file,
        LOCAL_KEY_NAME,
        collect,
        convert,
        policy=policy,
    )
    return EmbeddedClient(
        config=EmbeddedConfig(base_url=EMBEDDED_BASE_URL, api_key=secret),
        transport=InProcessTransport(server),
    )
