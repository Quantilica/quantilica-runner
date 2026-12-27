"""Conversão de uma fonte: decisão, especificação do filho e leitura dos relatórios.

``decide`` diz se vale converter, a partir do estado do último build aprovado, da visão
efetiva e das versões de contrato. ``run_build`` grava a especificação, roda o filho
(``build_child``) como passo da rodada e lê os relatórios que ele deixa. O estado do
build só é gravado depois que a auditoria é aprovada. Este módulo não importa o
analytics: conversa com o filho por arquivos JSON.
"""

from __future__ import annotations

import contextlib
import enum
import json
import os
import secrets
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

from quantilica.runner.contract_diff import (
    ContractError,
    ContractSnapshot,
    contract_changed,
    declaration_dropped,
    declaration_started,
)
from quantilica.runner.paths import Folders
from quantilica.runner.proc import Deadline, StepOutcome
from quantilica.runner.view import ViewReport

STATE_VERSION = 1
SPEC_VERSION = 1
CHILD_MODULE = "quantilica.runner.build_child"
#: Tempo que o filho tem para encerrar depois do SIGTERM, antes do SIGKILL ao grupo.
CHILD_GRACE_SECONDS = 120.0
#: Categorias do relatório da auditoria que reprovam o build mesmo com ``ok``.
MANIFEST_CATEGORIES = frozenset({"manifesto_divergente", "parquet_fora_do_manifesto"})
EXIT_DISK = 75
EXIT_TIMEOUT = 124
SIGNAL_EXITS = (129, 130, 143)


class BuildStateError(ValueError):
    """Arquivo de estado ou de pedido ilegível."""


# --- Arquivos ------------------------------------------------------------------


def write_json_atomic(path: Path, data: Any) -> None:
    """Grava JSON com temporário, ``fsync`` e ``os.replace``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    try:
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def read_json(path: Path) -> Any | None:
    """JSON do arquivo, ou ``None`` se não existe ou está ilegível."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _utc(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _now() -> datetime:
    return datetime.now(UTC)


# --- Estado do último build aprovado -------------------------------------------


@dataclass(frozen=True)
class BuildState:
    """``estado/build/<fonte>.json``: o último build aprovado da fonte."""

    assinatura: str
    pendentes: int
    snapshot: ContractSnapshot
    schema_version: int | None = None
    build_id: str | None = None
    build_run_id: str | None = None
    run_uid: str | None = None
    concluido_em: str | None = None
    arquivos: int = 0
    bytes: int = 0
    conversor: Mapping[str, str] = field(default_factory=dict)
    auditoria: Mapping[str, Any] = field(default_factory=dict)
    verificado_em: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "versao": STATE_VERSION,
            "assinatura": self.assinatura,
            "pendentes": self.pendentes,
            "contratos": self.snapshot.contratos(),
            "contract_version": self.snapshot.conversor,
            "layout_version": self.snapshot.layout,
            "schema_version": self.schema_version,
            "build_id": self.build_id,
            "build_run_id": self.build_run_id,
            "run_uid": self.run_uid,
            "concluido_em": self.concluido_em,
            "arquivos": self.arquivos,
            "bytes": self.bytes,
            "conversor": dict(self.conversor),
            "auditoria": dict(self.auditoria),
            **({"verificado_em": self.verificado_em} if self.verificado_em else {}),
        }

    @classmethod
    def from_json(cls, data: Any) -> BuildState:
        if not isinstance(data, Mapping) or data.get("versao") != STATE_VERSION:
            raise BuildStateError("estado do build com versão desconhecida")
        try:
            snapshot = ContractSnapshot.from_contratos(
                data["contratos"], data["layout_version"]
            )
            return cls(
                assinatura=str(data["assinatura"]),
                pendentes=int(data["pendentes"]),
                snapshot=snapshot,
                schema_version=data.get("schema_version"),
                build_id=data.get("build_id"),
                build_run_id=data.get("build_run_id"),
                run_uid=data.get("run_uid"),
                concluido_em=data.get("concluido_em"),
                arquivos=int(data.get("arquivos", 0)),
                bytes=int(data.get("bytes", 0)),
                conversor=dict(data.get("conversor") or {}),
                auditoria=dict(data.get("auditoria") or {}),
                verificado_em=data.get("verificado_em"),
            )
        except (KeyError, TypeError, ValueError, ContractError) as exc:
            raise BuildStateError(f"estado do build ilegível: {exc}") from exc


def load_build_state(folders: Folders, source: str) -> BuildState | None:
    """Estado gravado, ou ``None`` quando a fonte nunca construiu."""
    path = folders.build_state(source)
    if not path.exists():
        return None
    return BuildState.from_json(read_json(path))


def record_unchanged(
    folders: Folders,
    source: str,
    state: BuildState,
    view: ViewReport,
    *,
    now: Callable[[], datetime] = _now,
) -> BuildState:
    """Grava só assinatura, pendentes e ``verificado_em`` (decisão ``unchanged``)."""
    updated = BuildState(
        **{**state.__dict__, "assinatura": view.signature, "pendentes": view.pending,
           "verificado_em": _utc(now())}
    )  # fmt: skip
    write_json_atomic(folders.build_state(source), updated.to_json())
    return updated


# --- Pedido de reconstrução ----------------------------------------------------


def _optional_int(value: Any) -> int | None:
    return value if type(value) is int else None


@dataclass(frozen=True)
class RebuildRequest:
    """``estado/reconstrucao/<fonte>.json``."""

    pedida_em: str
    origem: Literal["pedido", "contrato"]
    contrato_antes: Mapping[str, Any] | None
    contrato_depois: Mapping[str, Any] | None
    autorizada: bool
    layout_antes: int | None = None
    layout_depois: int | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "pedida_em": self.pedida_em,
            "origem": self.origem,
            "contrato_antes": self.contrato_antes,
            "contrato_depois": self.contrato_depois,
            "autorizada": self.autorizada,
            "layout_antes": self.layout_antes,
            "layout_depois": self.layout_depois,
        }

    @classmethod
    def from_json(cls, data: Any) -> RebuildRequest:
        if not isinstance(data, Mapping) or data.get("origem") not in (
            "pedido",
            "contrato",
        ):
            raise BuildStateError("pedido de reconstrução ilegível")
        return cls(
            pedida_em=str(data.get("pedida_em", "")),
            origem=data["origem"],
            contrato_antes=data.get("contrato_antes"),
            contrato_depois=data.get("contrato_depois"),
            autorizada=data.get("autorizada") is True,
            layout_antes=_optional_int(data.get("layout_antes")),
            layout_depois=_optional_int(data.get("layout_depois")),
        )

    def authorizes(self, antes: ContractSnapshot, depois: ContractSnapshot) -> bool:
        """Autorizada **para esse par**: contrato que muda de novo a invalida."""
        if antes.layout != depois.layout and (
            self.layout_antes != antes.layout or self.layout_depois != depois.layout
        ):
            return False
        return (
            self.autorizada
            and self.origem == "contrato"
            and self.contrato_antes == antes.contratos()
            and self.contrato_depois == depois.contratos()
        )


def load_rebuild_request(folders: Folders, source: str) -> RebuildRequest | None:
    path = folders.rebuild_request(source)
    if not path.exists():
        return None
    try:
        return RebuildRequest.from_json(read_json(path))
    except BuildStateError:
        return None


def write_rebuild_request(
    folders: Folders,
    source: str,
    request: RebuildRequest,
) -> None:
    write_json_atomic(folders.rebuild_request(source), request.to_json())


def remove_rebuild_request(folders: Folders, source: str) -> None:
    with contextlib.suppress(FileNotFoundError):
        folders.rebuild_request(source).unlink()


# --- Decisão -------------------------------------------------------------------


@dataclass(frozen=True)
class Flags:
    """O que a linha de comando e o disco dizem sobre reconstruir."""

    #: ``--reconstruir``: pedido explícito, sem confirmação.
    rebuild: bool = False
    #: ``--confirmar-reconstrucao``.
    confirm: bool = False
    #: O pedido gravado em ``estado/reconstrucao``, se houver.
    request: RebuildRequest | None = None


DecisionKind = Literal["unchanged", "incremental", "rebuild", "rebuild_pending"]


@dataclass(frozen=True)
class Decision:
    """O que fazer com a conversão da fonte."""

    kind: DecisionKind
    reason: str
    #: ``pedido`` (``--reconstruir``), ``autorizada`` (confirmação) ou ``contrato``.
    origin: str | None = None
    warnings: tuple[str, ...] = ()

    @property
    def force(self) -> bool:
        return self.kind == "rebuild"

    @property
    def converts(self) -> bool:
        return self.kind in ("incremental", "rebuild")


def decide(
    state: BuildState | None,
    view: ViewReport,
    snapshot: ContractSnapshot,
    layout: int,
    flags: Flags,
) -> Decision:
    """Decide entre reconstruir, converter o que falta, pedir confirmação ou pular.

    ``layout`` é a versão atual do formato do lake; ``snapshot`` traz as versões de
    contrato lidas da geração em uso. O par de comparação é sempre o estado gravado do
    último build, não a geração anterior.
    """
    if flags.rebuild:
        return Decision("rebuild", "reconstrução pedida", origin="pedido")
    if state is None:
        return Decision("incremental", "primeiro build")
    warnings: list[str] = []
    before = state.snapshot
    if declaration_dropped(before, snapshot):
        warnings.append(
            "o conversor deixou de declarar a versão do contrato; "
            "vale o mapa por dataset"
        )
    if layout != before.layout or contract_changed(before, snapshot):
        what = "layout" if layout != before.layout else "contrato"
        if flags.confirm:
            return Decision(
                "rebuild", f"{what} mudou, confirmada na linha de comando",
                origin="autorizada", warnings=tuple(warnings),
            )  # fmt: skip
        if flags.request is not None and flags.request.authorizes(before, snapshot):
            return Decision(
                "rebuild", f"{what} mudou, autorizada", origin="autorizada",
                warnings=tuple(warnings),
            )  # fmt: skip
        return Decision(
            "rebuild_pending", f"{what} mudou e a reconstrução não foi autorizada",
            origin="contrato", warnings=tuple(warnings),
        )  # fmt: skip
    if declaration_started(before, snapshot):
        return Decision(
            "incremental", "o conversor passou a declarar a versão do contrato",
            warnings=tuple(warnings),
        )  # fmt: skip
    if view.pending > 0:
        return Decision(
            "incremental", "há versões pendentes de verificação",
            warnings=tuple(warnings),
        )  # fmt: skip
    if view.signature != state.assinatura:
        return Decision(
            "incremental", "a visão efetiva mudou", warnings=tuple(warnings)
        )  # fmt: skip
    if state.pendentes > 0:
        return Decision(
            "incremental", "o último build deixou versões pendentes",
            warnings=tuple(warnings),
        )  # fmt: skip
    return Decision("unchanged", "sem_mudanca", warnings=tuple(warnings))


def request_for(
    decision: Decision,
    state: BuildState | None,
    snapshot: ContractSnapshot,
    *,
    now: Callable[[], datetime] = _now,
) -> RebuildRequest | None:
    """O pedido a gravar em ``estado/reconstrucao`` para a decisão, se ela exige um."""
    if decision.kind == "rebuild" and decision.origin == "pedido":
        return RebuildRequest(
            _utc(now()), "pedido",
            state.snapshot.contratos() if state else None,
            snapshot.contratos(), True,
        )  # fmt: skip
    if decision.kind == "rebuild" and decision.origin == "autorizada" and state:
        # A confirmação na linha de comando precisa sobreviver a uma reconstrução
        # interrompida: a rodada seguinte não traz a opção.
        return RebuildRequest(
            _utc(now()), "contrato", state.snapshot.contratos(),
            snapshot.contratos(), True,
        )  # fmt: skip
    if decision.kind == "rebuild_pending" and state is not None:
        return RebuildRequest(
            _utc(now()), "contrato", state.snapshot.contratos(),
            snapshot.contratos(), False,
        )  # fmt: skip
    return None


def store_request(
    folders: Folders,
    source: str,
    decision: Decision,
    state: BuildState | None,
    snapshot: ContractSnapshot,
    *,
    now: Callable[[], datetime] = _now,
) -> None:
    """Grava o pedido da decisão sem apagar uma autorização que já vale para o par."""
    wanted = request_for(decision, state, snapshot, now=now)
    if wanted is None:
        return
    current = load_rebuild_request(folders, source)
    if current is not None:
        same_pair = (
            current.contrato_antes == wanted.contrato_antes
            and current.contrato_depois == wanted.contrato_depois
        )
        if same_pair and (current.autorizada or not wanted.autorizada):
            return
    write_rebuild_request(folders, source, wanted)


# --- Aprovação da auditoria ----------------------------------------------------


def approved(report: Mapping[str, Any], source: str) -> bool:
    """Aprovação estrita: ``ok``, publicação ``publicado`` e manifesto sem achado."""
    if report.get("ok") is not True:
        return False
    publication = (report.get("publicacao") or {}).get(source)
    if (
        not isinstance(publication, Mapping)
        or publication.get("resultado") != "publicado"
    ):
        return False
    findings = report.get("findings") or []
    return not any(
        isinstance(f, Mapping) and f.get("category") in MANIFEST_CATEGORIES
        for f in findings
    )


# --- Execução ------------------------------------------------------------------


class BuildContext(Protocol):
    """O que o build usa da rodada."""

    @property
    def folders(self) -> Folders: ...

    def executable(self, name: str) -> str: ...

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


@dataclass(frozen=True)
class BuildSettings:
    """Limites e recursos do filho, vindos do ``runner.toml``."""

    workers: int | None = None
    #: Memória por worker, em bytes.
    memory: int | None = None
    threads: int | None = None
    profile: str | None = None
    prevent_sleep: bool = False
    #: Segundos; ``None`` é sem limite.
    timeout: float | None = None
    check_disk: bool = True


@dataclass(frozen=True)
class BuildInput:
    """Tudo o que ``run_build`` precisa saber de fora da pasta de dados."""

    source: str
    build_run_id: str
    run_uid: str
    force: bool
    view: ViewReport
    snapshot: ContractSnapshot
    schema_version: int | None = None
    settings: BuildSettings = field(default_factory=BuildSettings)
    #: ``{"distribuicao": ..., "versao": ...}`` do conversor, para o estado.
    converter: Mapping[str, str] = field(default_factory=dict)
    known_exceptions: Sequence[str] = ()
    #: Só em teste: ``{fonte: "pacote.modulo:atributo"}``.
    converters: Mapping[str, str] | None = None


class BuildStatus(enum.StrEnum):
    APPROVED = "aprovado"
    REJECTED = "reprovado"
    FAILED = "falhou"
    TIMEOUT = "timeout"
    INTERRUPTED = "interrompido"
    DISK = "adiado_disco"


@dataclass(frozen=True)
class BuildResult:
    status: BuildStatus
    #: Código de saída da rodada para este resultado.
    exit_code: int
    reason: str
    #: O relatório do ``lake_build`` existe (marca ``build_concluido``).
    build_done: bool
    audit_ok: bool
    summary: Mapping[str, Any] | None = None
    audit: Mapping[str, Any] | None = None
    outcome: StepOutcome | None = None
    state: BuildState | None = None


def spec_path(folders: Folders, source: str, build_run_id: str) -> Path:
    return folders.build_runs(source) / f"spec-{build_run_id}.json"


def summary_path(folders: Folders, source: str, build_run_id: str) -> Path:
    return folders.build_runs(source) / f"{build_run_id}.json"


def audit_path(folders: Folders, source: str, build_run_id: str) -> Path:
    return folders.build_runs(source) / f"{build_run_id}.auditoria.json"


def before_path(folders: Folders, source: str) -> Path:
    return folders.build_state(source).with_name(f"{source}.antes.json")


def snapshot_parquets(lake_source: Path) -> list[dict[str, Any]]:
    """``(caminho, tamanho, mtime_ns)`` dos Parquets da fonte, por varredura única."""
    found: list[dict[str, Any]] = []
    pending = [lake_source]
    while pending:
        folder = pending.pop()
        try:
            with os.scandir(folder) as entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        pending.append(Path(entry.path))
                    elif entry.name.endswith(".parquet") and entry.is_file():
                        st = entry.stat()
                        found.append(
                            {
                                "caminho": os.path.relpath(entry.path, lake_source),
                                "tamanho": st.st_size,
                                "mtime_ns": st.st_mtime_ns,
                            }
                        )
        except FileNotFoundError:
            continue
    return sorted(found, key=lambda item: item["caminho"])


def write_before(folders: Folders, source: str) -> Path:
    """Grava o retrato dos Parquets antes de construir, se ainda não existe.

    Uma retomada ou uma reconstrução recomeçada mantém o retrato original: é o lake
    como estava antes do primeiro passo deste build.
    """
    path = before_path(folders, source)
    if not path.exists():
        write_json_atomic(path, snapshot_parquets(folders.lake_of(source)))
    return path


def clear_before(folders: Folders, source: str) -> None:
    with contextlib.suppress(FileNotFoundError):
        before_path(folders, source).unlink()


def _format_memory(value: int | None) -> str | None:
    if value is None:
        return None
    if value % 10**9 == 0:
        return f"{value // 10**9}GB"
    return f"{max(value // 10**6, 1)}MB"


def write_spec(ctx: BuildContext, request: BuildInput) -> Path:
    """Grava a especificação que o filho lê e devolve o caminho dela."""
    folders = ctx.folders
    source, run_id = request.source, request.build_run_id
    exceptions = ""
    if request.known_exceptions:
        target = folders.build_runs(source) / f"excecoes-{run_id}.txt"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("\n".join(request.known_exceptions) + "\n", encoding="utf-8")
        exceptions = os.fspath(target)
    settings = request.settings
    spec: dict[str, Any] = {
        "versao": SPEC_VERSION,
        "fonte": source,
        "view_root": os.fspath(folders.view_root),
        "lake_root": os.fspath(folders.lake),
        "scratch": os.fspath(folders.scratch(source)),
        "build_run_id": run_id,
        "force": request.force,
        "workers": settings.workers,
        "memory": _format_memory(settings.memory),
        "threads": settings.threads,
        "profile": settings.profile,
        "check_disk": settings.check_disk,
        "prevent_sleep": settings.prevent_sleep,
        "known_exceptions": exceptions,
    }
    if request.converters:
        spec["converters"] = dict(request.converters)
    path = spec_path(folders, source, run_id)
    write_json_atomic(path, spec)
    return path


def _result_of_exit(outcome: StepOutcome) -> tuple[BuildStatus, int, str] | None:
    """Mapeia a saída do filho; ``None`` quando ele terminou bem (exit 0)."""
    code = outcome.exit_code
    if outcome.timed_out or code == EXIT_TIMEOUT:
        return BuildStatus.TIMEOUT, EXIT_TIMEOUT, "tempo limite da conversão"
    if outcome.interrupted or outcome.signal is not None or code in SIGNAL_EXITS:
        return BuildStatus.INTERRUPTED, code, "conversão interrompida"
    if code == EXIT_DISK:
        return (
            BuildStatus.DISK,
            EXIT_DISK,
            "espaço em disco insuficiente para converter",
        )
    if code == 0:
        return None
    reason = outcome.error or (
        "a conversão terminou com erros" if code == 1 else f"saída {code} do filho"
    )
    return BuildStatus.FAILED, 1, reason


def run_build(
    ctx: BuildContext,
    request: BuildInput,
    *,
    now: Callable[[], datetime] = _now,
) -> BuildResult:
    """Roda o filho da conversão e lê o que ele deixou.

    Grava o retrato ``antes`` do lake, a especificação e executa o filho como passo da
    rodada (encerramento por líder, ``pausable=False``, ``TMPDIR`` no scratch). Só
    quando a auditoria é aprovada grava o estado do build e remove o pedido de
    reconstrução que a justificou.
    """
    folders, source, run_id = ctx.folders, request.source, request.build_run_id
    scratch = folders.scratch(source)
    scratch.mkdir(parents=True, exist_ok=True)
    folders.build_runs(source).mkdir(parents=True, exist_ok=True)
    write_before(folders, source)
    spec = write_spec(ctx, request)
    argv = [
        ctx.executable("python"),
        "-I",
        "-m",
        CHILD_MODULE,
        "--spec",
        os.fspath(spec),
    ]
    tmp = os.fspath(scratch)
    outcome = ctx.run_step(
        argv,
        name="conversao",
        graceful="leader",
        grace_seconds=CHILD_GRACE_SECONDS,
        pausable=False,
        deadline=Deadline(request.settings.timeout),
        env_extra={"TMPDIR": tmp, "TEMP": tmp, "TMP": tmp},
    )
    summary = read_json(summary_path(folders, source, run_id))
    summary = summary if isinstance(summary, dict) else None
    audit = read_json(audit_path(folders, source, run_id))
    audit = audit if isinstance(audit, dict) else None
    done = summary is not None
    mapped = _result_of_exit(outcome)
    if mapped is not None:
        status, code, reason = mapped
        return BuildResult(status, code, reason, done, False, summary, audit, outcome)
    if audit is None:
        return BuildResult(
            BuildStatus.FAILED, 1, "o filho não gravou o relatório da auditoria",
            done, False, summary, None, outcome,
        )  # fmt: skip
    if not approved(audit, source):
        return BuildResult(
            BuildStatus.REJECTED, 1, "auditoria reprovada", done, False,
            summary, audit, outcome,
        )  # fmt: skip
    publication = (audit.get("publicacao") or {}).get(source) or {}
    state = BuildState(
        assinatura=request.view.signature,
        pendentes=request.view.pending,
        snapshot=request.snapshot,
        schema_version=request.schema_version,
        build_id=publication.get("build_id"),
        build_run_id=run_id,
        run_uid=request.run_uid,
        concluido_em=_utc(now()),
        arquivos=request.view.count,
        bytes=request.view.bytes,
        conversor=dict(request.converter),
        auditoria={
            "resultado": publication.get("resultado"),
            "achados": len(audit.get("findings") or []),
        },
    )
    write_json_atomic(folders.build_state(source), state.to_json())
    if request.force:
        remove_rebuild_request(folders, source)
    return BuildResult(
        BuildStatus.APPROVED, 0, "auditoria aprovada", True, True, summary, audit,
        outcome, state,
    )  # fmt: skip
