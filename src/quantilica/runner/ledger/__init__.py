"""API pública do ledger embutido.

Os nomes são resolvidos sob demanda: importar um submódulo (``db``, ``clock``...)
não traz o servidor, o ``pydantic`` nem o ``httpx2``.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .dispatch import LedgerServer
    from .keys import HostKeys
    from .transport import EmbeddedClient, InProcessTransport, open_embedded_client
    from .wsgi import serve_loopback

_LAZY = {
    "LedgerServer": ".dispatch",
    "HostKeys": ".keys",
    "EmbeddedClient": ".transport",
    "InProcessTransport": ".transport",
    "open_embedded_client": ".transport",
    "serve_loopback": ".wsgi",
}

__all__ = [
    "EmbeddedClient",
    "HostKeys",
    "InProcessTransport",
    "LedgerServer",
    "open_embedded_client",
    "serve_loopback",
]


def __getattr__(name: str) -> Any:
    module = _LAZY.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(importlib.import_module(module, __name__), name)
    globals()[name] = value
    return value
