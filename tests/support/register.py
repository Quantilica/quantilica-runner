"""Registro de teste: guarda os arquivos e posta o lote no ledger.

É o que uma coleta de verdade faz depois de baixar, reduzido ao necessário: grava cada
arquivo em ``bruto/<fonte>/...``, pede ao depósito que o guarde por conteúdo e
registra a versão como verificada, com o caminho imutável que o contrato aceita.
O depósito entra por um ``Protocol``, de modo que este auxiliar não depende dele.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Protocol

from quantilica.core.ledger_contract import versioned_path

from quantilica.runner.ledgerapi import BatchOutcome, LedgerAccess

OBSERVED_AT = "2026-05-01T00:00:00Z"


class Storer(Protocol):
    """A parte do depósito que o registro usa (a assinatura de ``Deposit.store``)."""

    def store(
        self,
        raw: Path,
        original_path: str,
        sha256: str,
        *,
        mode_hint: int | None = None,
    ) -> Any: ...


def sha256_of(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def register_versions(
    access: LedgerAccess,
    source: str,
    bruto: Path,
    storer: Storer | None,
    files: Mapping[str, bytes],
    *,
    run_uid: str | None = None,
    observed_at: str = OBSERVED_AT,
) -> BatchOutcome:
    """Grava ``files`` (nome relativo -> conteúdo) e registra cada um como verificado.

    O caminho no ledger é ``<fonte>/<nome>``, e o arquivo fica em ``bruto/`` com esse
    mesmo caminho. ``access`` já abre o ledger com o escopo de chave do host.
    """
    items: list[dict[str, Any]] = []
    for name, content in files.items():
        original = f"{source}/{name}"
        target = bruto / original
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
        digest = sha256_of(content)
        if storer is not None:
            storer.store(target, original, digest)
        item: dict[str, Any] = {
            "event_id": str(uuid.uuid4()),
            "observed_at": observed_at,
            "source_id": source,
            "dataset_id": "dados",
            "original_path": original,
            "sha256": digest,
            "size_bytes": len(content),
            "url": f"https://exemplo.invalid/{original}",
            "verified": True,
            "gdrive_path": versioned_path(original, digest),
        }
        if run_uid is not None:
            item["run_uid"] = run_uid
        items.append(item)
    return access.post_batch(items)
