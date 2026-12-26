"""Interface de coleta: o que a rodada pede a quem baixa e registra os arquivos.

Este módulo define o protocolo ``Collection``, os tipos de resultado e o carregador.
Não há implementação de produção aqui: sem uma entrada no grupo de entry points
``quantilica.runner.collection``, ``load_collection`` devolve ``UnavailableCollection``
e uma fonte que precisa coletar sai com a mensagem de configuração (exit 78).

Ordem das chamadas numa rodada:

* com ``streams_during_sync``: ``start_registration`` -> ``check`` -> ``plan`` ->
  ``sync`` -> ``finish_registration``. O registro corre junto do ``sync`` e termina
  também depois de um ``sync`` que falhou e de uma exceção em ``check``, ``plan`` ou
  ``sync``, para drenar o que já foi baixado. Se o dreno falha, o ``pgid`` continua na
  trava para a recuperação de órfã encerrar o processo;
* sem ele: ``check`` -> ``plan`` -> ``sync`` -> ``register``.

Quem grava o ``pgid`` do registro concorrente na trava é a rodada, não a coleta. O
registro concorrente é um passo em segundo plano: a coleta o inicia com
``ctx.start_step`` (mesmo log, rastreador e marca de interrupção de ``run_step``) e o
drena com ``wait`` e ``terminate`` do ``StepHandle``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from importlib import metadata
from pathlib import Path
from typing import Any, Literal, Protocol

from .config import RunnerConfig
from .ledgerapi import CurrentVersion, LedgerAccess
from .locks import HeldSourceLock
from .paths import Folders
from .proc import Deadline, StepHandle, StepOutcome

ENTRY_POINT_GROUP = "quantilica.runner.collection"
ENTRY_POINT_NAME = "default"
UNAVAILABLE_MESSAGE = "a coleta desta fonte entra numa versão posterior do runner"


class CollectionUnavailable(RuntimeError):
    """Não há coleta instalada para a fonte."""

    def __init__(self, message: str = UNAVAILABLE_MESSAGE) -> None:
        super().__init__(message)


# --- modo do ``sync`` ------------------------------------------------------------


class SyncMode:
    """Base de ``Full`` e ``FromPlan``."""


@dataclass(frozen=True)
class Full(SyncMode):
    """Baixa tudo o que a fonte oferece."""


@dataclass(frozen=True)
class FromPlan(SyncMode):
    """Baixa só o que o arquivo de plano lista."""

    plan: Path
    force: bool


# --- resultados ------------------------------------------------------------------


@dataclass(frozen=True)
class StepResult:
    exit_code: int
    detail: str | None = None
    data: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SyncResult(StepResult):
    total: int = 0
    succeeded: int = 0
    failed: int = 0
    bytes_downloaded: int = 0
    errors: Sequence[str] = ()


@dataclass(frozen=True)
class RegisterResult(StepResult):
    registered: int = 0
    reobserved: int = 0
    skipped: int = 0
    bytes: int = 0


@dataclass(frozen=True)
class FetchResult(StepResult):
    fetched: int = 0
    still_missing: Sequence[CurrentVersion] = ()


class RegistrationHandle(Protocol):
    """O que ``start_registration`` devolve."""

    @property
    def pgid(self) -> int | None:
        """Grupo do processo de registro concorrente, se houver."""
        ...


# --- o que a coleta enxerga da rodada --------------------------------------------


class SourceInfo(Protocol):
    """A fonte da rodada: só o que a coleta lê."""

    @property
    def id(self) -> str: ...


class RoundContext(Protocol):
    """A rodada, como a coleta a enxerga.

    É o contrato mínimo; o contexto de verdade pode ter mais atributos.
    """

    @property
    def source(self) -> SourceInfo: ...

    @property
    def folders(self) -> Folders: ...

    @property
    def lock(self) -> HeldSourceLock: ...

    @property
    def ledger(self) -> LedgerAccess: ...

    @property
    def deposit(self) -> Any: ...

    @property
    def capabilities(self) -> Any: ...

    def executable(self, name: str) -> str: ...

    def env(self) -> Mapping[str, str]: ...

    def run_step(
        self,
        argv: Sequence[str],
        *,
        name: str,
        env_extra: Mapping[str, str] | None = None,
        pausable: bool = True,
        graceful: Literal["group", "leader"] = "group",
        grace_seconds: float = 10,
        deadline: Deadline | None = None,
    ) -> StepOutcome: ...

    def start_step(
        self,
        argv: Sequence[str],
        *,
        name: str,
        env_extra: Mapping[str, str] | None = None,
        pausable: bool = False,
    ) -> StepHandle:
        """Inicia um passo em segundo plano, em grupo próprio, e devolve o handle."""
        ...


class Collection(Protocol):
    """Baixa os arquivos da fonte e os registra no ledger."""

    #: ``True``: o registro corre junto do ``sync`` (o ``ingest stream``).
    streams_during_sync: bool

    def check(self, ctx: RoundContext, *, out: Path) -> StepResult: ...

    def plan(self, ctx: RoundContext, *, raw_plan: Path, plan: Path) -> StepResult: ...

    def start_registration(self, ctx: RoundContext) -> RegistrationHandle:
        """Só com ``streams_during_sync``."""
        ...

    def sync(self, ctx: RoundContext, mode: SyncMode) -> SyncResult: ...

    def finish_registration(
        self, handle: RegistrationHandle, *, drain_seconds: int
    ) -> RegisterResult: ...

    def register(self, ctx: RoundContext) -> RegisterResult:
        """O caso sem registro concorrente."""
        ...

    def send_replica(self, ctx: RoundContext) -> StepResult: ...

    def fetch_missing(
        self, ctx: RoundContext, missing: Sequence[CurrentVersion]
    ) -> FetchResult: ...


class UnavailableCollection:
    """Coleta ausente: todo método levanta ``CollectionUnavailable``."""

    streams_during_sync = False

    def require(self) -> None:
        raise CollectionUnavailable()

    def check(self, ctx: RoundContext, *, out: Path) -> StepResult:
        raise CollectionUnavailable()

    def plan(self, ctx: RoundContext, *, raw_plan: Path, plan: Path) -> StepResult:
        raise CollectionUnavailable()

    def start_registration(self, ctx: RoundContext) -> RegistrationHandle:
        raise CollectionUnavailable()

    def sync(self, ctx: RoundContext, mode: SyncMode) -> SyncResult:
        raise CollectionUnavailable()

    def finish_registration(
        self, handle: RegistrationHandle, *, drain_seconds: int
    ) -> RegisterResult:
        raise CollectionUnavailable()

    def register(self, ctx: RoundContext) -> RegisterResult:
        raise CollectionUnavailable()

    def send_replica(self, ctx: RoundContext) -> StepResult:
        raise CollectionUnavailable()

    def fetch_missing(
        self, ctx: RoundContext, missing: Sequence[CurrentVersion]
    ) -> FetchResult:
        raise CollectionUnavailable()


def require_collection(collection: Collection) -> None:
    """Levanta ``CollectionUnavailable`` se a coleta é a ausente.

    Quem prepara a rodada de uma fonte com papel de coletar converte a exceção em
    exit 78 com a mensagem dela.
    """
    require = getattr(collection, "require", None)
    if callable(require):
        require()


CollectionFactory = Callable[[RunnerConfig, SourceInfo], Collection]


def _default_entry_points() -> Sequence[metadata.EntryPoint]:
    return tuple(metadata.entry_points(group=ENTRY_POINT_GROUP))


def load_collection(
    cfg: RunnerConfig,
    source: SourceInfo,
    *,
    entry_points: Callable[[], Sequence[metadata.EntryPoint]] = _default_entry_points,
) -> Collection:
    """Carrega a coleta da entrada ``default`` do grupo, ou a ausente.

    A entrada aponta para uma função ``(cfg, source) -> Collection``.
    """
    for ep in entry_points():
        if ep.name == ENTRY_POINT_NAME:
            factory: CollectionFactory = ep.load()
            return factory(cfg, source)
    return UnavailableCollection()
