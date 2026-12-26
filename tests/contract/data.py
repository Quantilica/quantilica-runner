"""Pedidos de exemplo da suíte de contrato (conteúdo único por fonte)."""

from __future__ import annotations

import hashlib
import uuid
from typing import Any

from quantilica.core.ledger_contract import versioned_path

#: Hora fixa dos eventos: depois de 2000 e no passado, igual nos dois alvos.
EARLY = "2026-05-01T00:00:00Z"
MIDDLE = "2026-05-01T01:00:00Z"
LATE = "2026-05-02T00:00:00Z"


def sha(content: str) -> str:
    return hashlib.sha256(content.encode()).hexdigest()


def uid() -> str:
    return str(uuid.uuid4())


def item(
    source: str,
    name: str,
    content: str,
    *,
    verified: bool = False,
    gdrive_path: str | None = None,
    observed_at: str = EARLY,
    **over: Any,
) -> dict[str, Any]:
    """Item de lote. O conteúdo leva o nome da fonte: o portal deduplica por SHA."""
    path = f"{source}/dados/{name}"
    digest = sha(f"{source}:{content}")
    body: dict[str, Any] = {
        "event_id": uid(),
        "observed_at": observed_at,
        "source_id": source,
        "dataset_id": "dados",
        "original_path": path,
        "sha256": digest,
        "size_bytes": len(content),
        "url": f"https://exemplo.invalid/{path}",
    }
    if verified:
        body["verified"] = True
        body["gdrive_path"] = gdrive_path or path
    body.update(over)
    return body


def pair(entry: dict[str, Any]) -> dict[str, str]:
    """Item de ``POST batch/plan`` a partir de um item de lote."""
    return {"original_path": entry["original_path"], "sha256": entry["sha256"]}


def immutable(entry: dict[str, Any]) -> str:
    """Destino imutável (``_versoes/``) que o plano devolve ao desviar."""
    return versioned_path(entry["original_path"], entry["sha256"])
