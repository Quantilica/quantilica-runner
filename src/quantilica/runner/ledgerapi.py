"""Acesso do runner ao ledger: o que a rodada lê e grava, atrás de um protocolo.

``LedgerAccess`` é a interface que o resto do pacote usa. ``EmbeddedLedgerAccess`` a
implementa com um ``httpx2.Client`` sobre o transporte em processo do servidor
embutido; um cliente com fila durável (ou o modo servidor) pode trocá-lo sem mexer
em quem chama. Este é o único módulo de execução que fala HTTP com o ledger.

Toda abertura do ledger usa o mesmo escopo de chave (``config.key_scope``), porque
``open_embedded_client`` substitui as listas da chave a cada abertura. O ``holder``
de toda concessão é o ``host.id``.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol, Self
from urllib.parse import quote

import httpx2

from quantilica.runner.ledger import EmbeddedClient, open_embedded_client

from .config import RunnerConfig, key_scope
from .paths import Folders

# Cada pedido em processo seria um INFO "HTTP Request" no terminal do operador, com a
# URL fictícia do transporte; só avisos e erros do cliente interessam.
logging.getLogger("httpx2").setLevel(logging.WARNING)

#: Prefixo das rotas administrativas do ledger.
API_PREFIX = "/api/v2/admin/ingest"
#: Campo do item vigente com o caminho do objeto guardado. É o nome do contrato de
#: hoje; mudá-lo no contrato exige trocar só esta constante.
GDRIVE_FIELD = "gdrive_path"
#: Campo do item vigente com o motivo de o objeto não valer (``not-verified``,
#: ``reused``) ou ``None`` quando está verificado.
GDRIVE_ISSUE_FIELD = "gdrive_issue"
#: Valor do parâmetro ``with`` que pede o estado do depósito junto dos vigentes.
WITH_PARAM = "gdrive"
#: Itens por página da lista de vigentes (o máximo do servidor).
PAGE_SIZE = 50_000
#: Quantas vezes a listagem recomeça quando o plano muda no meio (412).
MAX_LISTING_RESTARTS = 3


class LedgerError(Exception):
    """Resposta de erro do ledger (``application/problem+json``)."""

    def __init__(self, status: int, problem: Mapping[str, Any], where: str) -> None:
        self.status = status
        self.problem = dict(problem)
        self.type = str(problem.get("type", "")).rsplit("/", 1)[-1]
        self.detail = str(problem.get("detail") or problem.get("title") or "")
        self.where = where
        super().__init__(f"{where}: HTTP {status} {self.type}: {self.detail}")


class LeaseHeld(LedgerError):
    """A concessão está com outro dono (409). ``lease`` traz a atual, se vier."""

    @property
    def lease(self) -> Mapping[str, Any] | None:
        value = self.problem.get("lease")
        return value if isinstance(value, dict) else None


class ListingChanged(LedgerError):
    """O plano da fonte mudou durante a leitura em todas as tentativas (412)."""


@dataclass(frozen=True)
class CurrentVersion:
    """Uma versão vigente de uma fonte, como o ledger a lista."""

    path: str
    sha256: str
    size_bytes: int | None
    source_id: str
    dataset_id: str
    version_id: int
    url: str = ""
    observed_at: str | None = None
    #: Caminho do objeto guardado quando a versão está verificada; senão ``None``.
    gdrive_path: str | None = None
    #: ``None`` quer dizer verificada; ``not-verified`` e ``reused`` a deixam de fora.
    gdrive_issue: str | None = None

    @property
    def verified(self) -> bool:
        return self.gdrive_issue is None and self.gdrive_path is not None

    @classmethod
    def from_wire(cls, item: Mapping[str, Any]) -> CurrentVersion:
        return cls(
            path=item["path"],
            sha256=item["sha256"],
            size_bytes=item.get("size_bytes"),
            source_id=item["source_id"],
            dataset_id=item.get("dataset_id", ""),
            version_id=item["version_id"],
            url=item.get("url", ""),
            observed_at=item.get("observed_at"),
            gdrive_path=item.get(GDRIVE_FIELD),
            gdrive_issue=item.get(GDRIVE_ISSUE_FIELD),
        )


@dataclass(frozen=True)
class CurrentListing:
    """Todas as vigentes de uma fonte, de uma leitura estável."""

    source_id: str
    #: Assinatura do plano da fonte: serve só para a estabilidade da leitura.
    signature: str
    items: tuple[CurrentVersion, ...]


@dataclass(frozen=True)
class SourcePlan:
    """Assinatura e contagens do plano de uma fonte."""

    source_id: str
    signature: str
    count: int
    size_bytes: int
    without_size: int = 0
    excluded: int = 0
    path_excluded: int = 0


@dataclass(frozen=True)
class Lease:
    name: str
    holder: str
    acquired_at: str
    renewed_at: str
    expires_at: str
    details: Mapping[str, Any] | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> Lease:
        return cls(
            name=data["name"],
            holder=data["holder"],
            acquired_at=data["acquired_at"],
            renewed_at=data["renewed_at"],
            expires_at=data["expires_at"],
            details=data.get("details"),
        )


@dataclass(frozen=True)
class OpenedRun:
    run_uid: str
    #: ``False`` quando a execução já existia (abrir é idempotente).
    created: bool
    status: str = "running"


@dataclass(frozen=True)
class BatchPlanResult:
    """Decisão do ledger para um par (caminho, sha256)."""

    index: int
    original_path: str
    sha256: str
    action: str
    gdrive_path: str | None
    diverted: bool
    reason: str | None = None


@dataclass(frozen=True)
class BatchOutcome:
    """Resposta de ``POST batch``: um resultado por item e as contagens."""

    results: tuple[Mapping[str, Any], ...] = field(default_factory=tuple)
    counts: Mapping[str, int] = field(default_factory=dict)


class LedgerAccess(Protocol):
    """O que a rodada faz no ledger. ``holder`` é fixo em ``host.id``."""

    holder: str

    def current(self, source: str) -> CurrentListing: ...

    def plan(self, source: str) -> SourcePlan: ...

    def exceptions(self, source: str | None = None) -> tuple[str, ...]: ...

    def open_run(
        self,
        run_uid: str | uuid.UUID,
        *,
        fetcher: str,
        command: str,
        slug: str = "",
        started_at: dt.datetime | None = None,
        hostname: str | None = None,
        git_sha: str | None = None,
        log_path: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> OpenedRun: ...

    def close_run(
        self,
        run_uid: str | uuid.UUID,
        *,
        status: str,
        exit_code: int | None = None,
        duration_s: int | None = None,
        finished_at: dt.datetime | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None: ...

    def acquire_lease(
        self,
        name: str,
        *,
        ttl_seconds: int | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> Lease: ...

    def renew_lease(self, name: str, *, ttl_seconds: int | None = None) -> Lease: ...

    def release_lease(self, name: str) -> bool: ...

    def plan_batch(
        self, pairs: Iterable[tuple[str, str]]
    ) -> tuple[BatchPlanResult, ...]: ...

    def post_batch(self, items: Sequence[Mapping[str, Any]]) -> BatchOutcome: ...

    def close(self) -> None: ...


def _iso(value: dt.datetime) -> str:
    return value.isoformat()


def _drop_none(data: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in data.items() if v is not None}


class EmbeddedLedgerAccess:
    """``LedgerAccess`` sobre o servidor embutido, via ``httpx2`` em processo."""

    def __init__(self, emb: EmbeddedClient, holder: str) -> None:
        self.holder = holder
        self._emb = emb
        self._http = httpx2.Client(
            transport=emb.transport,
            base_url=emb.config.base_url + API_PREFIX,
            headers={
                "Authorization": f"Bearer {emb.config.api_key}",
                "X-Actor": emb.config.actor,
            },
        )

    @classmethod
    def open(cls, cfg: RunnerConfig, folders: Folders | None = None) -> Self:
        """Abre o ledger da instalação com o escopo de chave do host inteiro."""
        folders = folders or Folders.from_config(cfg)
        collect, convert = key_scope(cfg)
        emb = open_embedded_client(
            folders.ledger_db,
            folders.ledger_key,
            collect=collect,
            convert=convert,
        )
        return cls(emb, cfg.host.id)

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # --- chamada -------------------------------------------------------------

    def _call(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        body: Any = None,
    ) -> tuple[int, Any]:
        content = None if body is None else json.dumps(body, ensure_ascii=False)
        headers = {"Content-Type": "application/json"} if content is not None else {}
        response = self._http.request(
            method,
            path,
            params=None if params is None else _drop_none(params),
            content=content,
            headers=headers,
        )
        status = response.status_code
        if status < 300:
            data = response.json() if response.content else None
            return status, data
        try:
            problem = response.json()
        except ValueError:
            problem = {"title": response.text}
        if not isinstance(problem, dict):
            problem = {"title": str(problem)}
        where = f"{method} {path}"
        if status == 409 and "lease" in problem:
            raise LeaseHeld(status, problem, where)
        raise LedgerError(status, problem, where)

    # --- leitura -------------------------------------------------------------

    def current(self, source: str) -> CurrentListing:
        """Vigentes da fonte, paginadas, de uma leitura estável.

        A primeira página fixa a assinatura do plano e as seguintes a repetem. Se o
        servidor responde 412 (o plano mudou durante a leitura), recomeça, até
        ``MAX_LISTING_RESTARTS`` vezes.
        """
        path = f"/sources/{quote(source, safe='')}/current"
        last: LedgerError | None = None
        for _ in range(MAX_LISTING_RESTARTS + 1):
            try:
                return self._read_listing(source, path)
            except LedgerError as error:
                if error.status != 412:
                    raise
                last = error
        assert last is not None
        raise ListingChanged(last.status, last.problem, last.where)

    def _read_listing(self, source: str, path: str) -> CurrentListing:
        signature: str | None = None
        after: str | None = None
        items: list[CurrentVersion] = []
        while True:
            _, page = self._call(
                "GET",
                path,
                params={
                    "with": WITH_PARAM,
                    "limit": PAGE_SIZE,
                    "after": after,
                    "signature": signature,
                },
            )
            if signature is None:
                signature = str(page["signature"])
            items.extend(CurrentVersion.from_wire(i) for i in page["data"])
            after = page["meta"].get("next_after")
            if after is None:
                return CurrentListing(source, signature, tuple(items))

    def plan(self, source: str) -> SourcePlan:
        _, data = self._call("GET", f"/sources/{quote(source, safe='')}/plan")
        return SourcePlan(
            source_id=data["source_id"],
            signature=data["signature"],
            count=data["count"],
            size_bytes=data["size_bytes"],
            without_size=data.get("without_size", 0),
            excluded=data.get("excluded", 0),
            path_excluded=data.get("path_excluded", 0),
        )

    def exceptions(self, source: str | None = None) -> tuple[str, ...]:
        """Caminhos das exceções de auditoria vigentes (da fonte, ou todas)."""
        _, data = self._call("GET", "/exceptions", params={"source_id": source})
        return tuple(sorted(item["path"] for item in data["data"]))

    # --- execuções -----------------------------------------------------------

    def open_run(
        self,
        run_uid: str | uuid.UUID,
        *,
        fetcher: str,
        command: str,
        slug: str = "",
        started_at: dt.datetime | None = None,
        hostname: str | None = None,
        git_sha: str | None = None,
        log_path: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> OpenedRun:
        body = _drop_none(
            {
                "run_uid": str(run_uid),
                "fetcher": fetcher,
                "command": command,
                "slug": slug,
                "started_at": None if started_at is None else _iso(started_at),
                "hostname": hostname,
                "git_sha": git_sha,
                "log_path": log_path,
                "details": None if details is None else dict(details),
            }
        )
        _, data = self._call("POST", "/runs", body=body)
        return OpenedRun(
            run_uid=data["data"]["run_uid"],
            created=bool(data["created"]),
            status=data["data"]["status"],
        )

    def close_run(
        self,
        run_uid: str | uuid.UUID,
        *,
        status: str,
        exit_code: int | None = None,
        duration_s: int | None = None,
        finished_at: dt.datetime | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        body = _drop_none(
            {
                "status": status,
                "exit_code": exit_code,
                "duration_s": duration_s,
                "finished_at": None if finished_at is None else _iso(finished_at),
                "details": None if details is None else dict(details),
            }
        )
        self._call("PATCH", f"/runs/{run_uid}", body=body)

    # --- concessões ----------------------------------------------------------

    def acquire_lease(
        self,
        name: str,
        *,
        ttl_seconds: int | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> Lease:
        body = _drop_none(
            {
                "name": name,
                "holder": self.holder,
                "ttl_seconds": ttl_seconds,
                "details": None if details is None else dict(details),
            }
        )
        _, data = self._call("POST", "/leases", body=body)
        return Lease.from_wire(data["data"])

    def renew_lease(self, name: str, *, ttl_seconds: int | None = None) -> Lease:
        body = _drop_none({"holder": self.holder, "ttl_seconds": ttl_seconds})
        _, data = self._call("PUT", f"/leases/{quote(name, safe=':')}", body=body)
        return Lease.from_wire(data["data"])

    def release_lease(self, name: str) -> bool:
        """Solta a concessão; devolve ``False`` se já estava livre."""
        _, data = self._call(
            "DELETE",
            f"/leases/{quote(name, safe=':')}",
            params={"holder": self.holder},
        )
        return bool(data["released"])

    # --- lote ----------------------------------------------------------------

    def plan_batch(
        self, pairs: Iterable[tuple[str, str]]
    ) -> tuple[BatchPlanResult, ...]:
        """Pergunta ao ledger o destino de cada par (caminho, sha256); não grava."""
        items = [{"original_path": p, "sha256": s} for p, s in pairs]
        _, data = self._call("POST", "/batch/plan", body={"items": items})
        return tuple(
            BatchPlanResult(
                index=r["index"],
                original_path=r["original_path"],
                sha256=r["sha256"],
                action=r["action"],
                gdrive_path=r["gdrive_path"],
                diverted=bool(r["diverted"]),
                reason=r.get("reason"),
            )
            for r in data["results"]
        )

    def post_batch(self, items: Sequence[Mapping[str, Any]]) -> BatchOutcome:
        """Grava o lote de versões (idempotente por ``event_id``)."""
        _, data = self._call("POST", "/batch", body={"items": [dict(i) for i in items]})
        return BatchOutcome(tuple(data["results"]), dict(data["counts"]))
