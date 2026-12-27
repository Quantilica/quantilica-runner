"""Etapa de conversão da rodada: slot, concessão, visão, decisão e filho do build.

``stage_conversao`` solta o slot de coleta, toma um de ``cpu-analysis``, abre a
execução no ledger, toma a concessão ``lake:build:<fonte>`` (renovada em segundo
plano enquanto a etapa durar), monta a visão, decide o que converter e roda o filho do
build (``build.run_build``). Tudo o que a retomada precisa fica em ``dados`` da etapa
no ``ativa.json``: ``build_run_id``, ``build_tentativa``, ``build_force``,
``build_concluido`` e ``auditoria_ok``.

Retomada de uma conversão que não terminou:

* o run do ``lake_build`` está completo (a queda veio depois do fechamento): mesmo
  ``build_run_id``; o filho pula a conversão e vai à auditoria;
* run incompleto de um build incremental: mesmo ``build_run_id`` e o ``lake_build``
  retoma o run, pulando o que já converteu;
* run incompleto de uma reconstrução: mesmo ``build_run_id`` e ``force`` outra vez, e
  o ``lake_build`` retoma o run com ``force`` (pula o que já converteu, reconverte o
  resto por cima do lake antigo). Isso exige um analytics que saiba retomar run com
  ``force`` (``RESUMES_FORCED_RUN``), conferido no Python da geração; sem isso o
  comportamento é o antigo: ``build_run_id`` novo e ``force`` outra vez, recomeçando do
  zero, porque retomar com ``force`` falso pularia os arquivos que o lake ainda guarda
  do contrato antigo;
* run incompleto de um incremental, mas a decisão agora é reconstruir: ``build_run_id``
  novo e ``force``.

O pedido de reconstrução em ``estado/reconstrucao`` só sai depois da auditoria
aprovada; uma rodada que acaba em prazo, adiamento ou sinal deixa a seguinte decidir
reconstruir de novo.
"""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from quantilica.runner import build
from quantilica.runner.build import (
    BuildInput,
    BuildResult,
    BuildSettings,
    BuildStatus,
    Decision,
    Flags,
)
from quantilica.runner.collection import CollectionUnavailable
from quantilica.runner.collection import RoundContext as CollectionContext
from quantilica.runner.contract_diff import (
    ContractError,
    ContractSnapshot,
    describe_change,
)
from quantilica.runner.ledgerapi import CurrentVersion, LeaseHeld, LedgerAccess
from quantilica.runner.pools import HeldSlot
from quantilica.runner.run import exitcodes, state
from quantilica.runner.run.context import RoundContext, StageResult
from quantilica.runner.units import default_build_limits
from quantilica.runner.view import ViewReport, build_view

#: Pool dos slots da conversão.
CONVERT_POOL = "cpu-analysis"
#: Prazo da concessão e, a cada terço dele, a renovação.
LEASE_TTL = 900
LEASE_NAME = "lake:build:{fonte}"
#: Pasta dos runs dentro do lake e o evento que fecha um run.
RUN_DIRNAME = ".build"
RUN_COMPLETE_EVENT = "run_complete"
#: Tempo máximo da sonda de capacidade do analytics da geração.
PROBE_TIMEOUT = 120
_PROBE_CODE = (
    "import sys\n"
    "from quantilica.analytics.lake_build import RESUMES_FORCED_RUN as r\n"
    "sys.exit(0 if r is True else 1)\n"
)


# --- versões de contrato -------------------------------------------------------


def lake_versions() -> tuple[int, int]:
    """``(layout, esquema)`` do formato do lake, lidas do core instalado."""
    from quantilica.core.lake import LAYOUT_VERSION, SCHEMA_VERSION

    return LAYOUT_VERSION, SCHEMA_VERSION


def contract_of(
    ctx: RoundContext, layout: int
) -> tuple[ContractSnapshot, dict[str, str]]:
    """Versões de contrato da fonte e o conversor, como a geração em uso as declara.

    ``geracao.json`` traz ``contratos`` por fonte: ``conversor``, ``datasets``,
    ``pacote`` e ``versao``. Sem a entrada da fonte, o conversor não declara versão.
    """
    declared: Any = {}
    if ctx.geracao is not None:
        found = ctx.geracao.data.get("contratos") or {}
        if not isinstance(found, Mapping):
            raise ContractError("'contratos' do geracao.json deve ser um objeto")
        declared = found.get(ctx.source.id) or {}
    if not isinstance(declared, Mapping):
        raise ContractError(f"contratos.{ctx.source.id} deve ser um objeto")
    snapshot = ContractSnapshot.from_contratos(
        {k: declared[k] for k in ("conversor", "datasets") if k in declared}, layout
    )
    converter = {
        key: str(declared[source])
        for key, source in (("distribuicao", "pacote"), ("versao", "versao"))
        if declared.get(source) is not None
    }
    return snapshot, converter


# --- run do lake ---------------------------------------------------------------


def run_is_complete(lake: Path, run_id: str) -> bool:
    """A última linha do run do ``lake_build`` é o fechamento."""
    path = lake / RUN_DIRNAME / f"{run_id}.jsonl"
    try:
        lines = [x for x in path.read_text(encoding="utf-8").splitlines() if x]
        last = json.loads(lines[-1])
    except (OSError, ValueError, IndexError):
        return False
    return isinstance(last, dict) and last.get("event") == RUN_COMPLETE_EVENT


def generation_resumes_forced_run(ctx: RoundContext) -> bool:
    """O analytics da geração em uso retoma um run iniciado com ``force``.

    Por capacidade, não por versão: pergunta ao Python da geração se o
    ``quantilica.analytics.lake_build`` expõe ``RESUMES_FORCED_RUN``. Uma versão
    anterior não tem a constante; qualquer falha da sonda vale falso, que mantém o
    comportamento antigo (recomeçar do zero).
    """
    try:
        done = subprocess.run(
            [ctx.executable("python"), "-I", "-c", _PROBE_CODE],
            env=ctx.env(),
            capture_output=True,
            timeout=PROBE_TIMEOUT,
            check=False,
        )
    except (OSError, RuntimeError, subprocess.SubprocessError):
        return False
    return done.returncode == 0


@dataclass(frozen=True)
class BuildPlan:
    """Qual run do ``lake_build`` esta rodada usa."""

    run_id: str
    attempt: int
    force: bool
    #: O run anterior já estava fechado: vai à auditoria sem converter.
    closed: bool = False


def plan_build(
    ctx: RoundContext, decision: Decision, lake: Path, *, resuming: bool
) -> BuildPlan:
    """Aplica a tabela de retomada aos dados que a tentativa anterior gravou."""
    prior = ctx.previous_data("conversao") if resuming else {}
    previous = prior.get("build_run_id")
    if not isinstance(previous, str) or not previous:
        return BuildPlan(f"{ctx.run_uid}-1", 1, decision.force)
    attempt = int(prior.get("build_tentativa") or 1)
    was_forced = bool(prior.get("build_force"))
    if prior.get("build_concluido") or run_is_complete(lake, previous):
        return BuildPlan(previous, attempt, was_forced, closed=True)
    if was_forced and generation_resumes_forced_run(ctx):
        # O run foi iniciado com force e o analytics o retoma com force.
        return BuildPlan(previous, attempt, True)
    if was_forced or decision.force:
        return BuildPlan(f"{ctx.run_uid}-{attempt + 1}", attempt + 1, True)
    return BuildPlan(previous, attempt, False)


# --- concessão -----------------------------------------------------------------


class LeaseKeeper:
    """Renova a concessão a cada terço do prazo, numa thread, até ``stop``."""

    def __init__(self, ledger: LedgerAccess, name: str, ttl: int, say: Any) -> None:
        self._ledger = ledger
        self._name = name
        self._ttl = ttl
        self._say = say
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="renova-concessao", daemon=True
        )
        #: Motivo da perda da concessão, se houve.
        self.lost: str | None = None
        self.renewals = 0

    def start(self) -> None:
        self._thread.start()

    def _run(self) -> None:
        interval = self._ttl / 3
        while not self._stop.wait(interval):
            try:
                self._ledger.renew_lease(self._name, ttl_seconds=self._ttl)
                self.renewals += 1
            except LeaseHeld as error:
                self.lost = str(error)
                self._say(f"[Aviso] a concessão {self._name} passou a outro dono")
                return
            except Exception as error:
                self._say(f"[Aviso] não consegui renovar {self._name}: {error}")

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=10)


# --- visão ---------------------------------------------------------------------


def _view(ctx: RoundContext) -> ViewReport:
    assert ctx.ledger is not None and ctx.deposit is not None and ctx.lock is not None
    return build_view(
        ctx.ledger,
        ctx.deposit,
        ctx.folders.bruto,
        ctx.folders.view_root,
        ctx.source.id,
        ctx.lock,
        subdir=ctx.source.subpasta_bruto,
    )


def _view_block(report: ViewReport) -> dict[str, Any]:
    return {
        "assinatura": report.signature,
        "arquivos": report.count,
        "pendentes": report.pending,
        "ausentes": len(report.missing),
        "adulterados": len(report.tampered),
        "removidos": report.removed,
    }


def _fetch_missing(ctx: RoundContext, report: ViewReport) -> ViewReport:
    """Traz pela réplica o que falta e monta a visão de novo; sem réplica, nada."""
    collection = ctx.collection
    if not report.missing or collection is None or not ctx.cfg.replica.destino:
        return report
    assert ctx.ledger is not None
    wanted = set(report.missing)
    missing: list[CurrentVersion] = [
        item for item in ctx.ledger.current(ctx.source.id).items if item.path in wanted
    ]
    ctx.say(f"[Aviso] {len(missing)} arquivos ausentes; buscando na réplica")
    try:
        fetched = collection.fetch_missing(cast(CollectionContext, ctx), missing)
    except CollectionUnavailable as error:
        ctx.say(f"[Aviso] {error}")
        return report
    if fetched.exit_code != 0:
        ctx.say(f"[Aviso] a busca na réplica saiu com {fetched.exit_code}")
        return report
    return _view(ctx)


# --- etapa ---------------------------------------------------------------------


def _failure(ctx: RoundContext, code: int, message: str, **extra: Any) -> StageResult:
    ctx.say(f"[Erro] {message}")
    return StageResult(code, detail=message, stop=True, **extra)


def _result_of_build(ctx: RoundContext, result: BuildResult) -> StageResult:
    outcome = result.outcome
    signal = outcome.signal if outcome is not None else None
    if result.status is BuildStatus.APPROVED:
        return StageResult(0)
    ctx.say(f"[Erro] {result.reason}")
    return StageResult(result.exit_code, detail=result.reason, signal=signal, stop=True)


def _publication_of(audit: Mapping[str, Any] | None, source: str) -> str | None:
    found = ((audit or {}).get("publicacao") or {}).get(source) or {}
    value = found.get("resultado") if isinstance(found, Mapping) else None
    return value if isinstance(value, str) else None


def _flags(ctx: RoundContext) -> Flags:
    request = build.load_rebuild_request(ctx.folders, ctx.source.id)
    # Um pedido explícito que não chegou ao fim vale também para a rodada seguinte,
    # que já não traz a opção.
    explicit = request is not None and request.origem == "pedido" and request.autorizada
    return Flags(
        rebuild=ctx.opts.reconstruir or explicit,
        confirm=ctx.opts.confirmar_reconstrucao,
        request=request,
    )


def _settings(ctx: RoundContext) -> BuildSettings:
    config = ctx.source_config.build
    workers, memory = config.workers, config.memoria
    limits = default_build_limits(
        ctx.cfg,
        ctx.source_config,
        ctx.services.meminfo(),
        ctx.services.cpus or os.cpu_count,
    )
    if limits is not None:
        workers, memory = workers or limits[0], limits[1]
    return BuildSettings(
        workers=workers,
        memory=memory,
        threads=config.threads,
        profile=config.perfil,
        prevent_sleep=config.manter_acordado,
        timeout=ctx.cfg.limites.timeout_build,
    )


def _pending_message(
    before: ContractSnapshot | None, after: ContractSnapshot, layout: int
) -> str:
    if before is None:
        return "reconstrução pendente de confirmação"
    changes = describe_change(before, after)
    if layout != before.layout:
        changes.append(f"layout {before.layout} -> {layout}")
    return "reconstrução pendente de confirmação: " + "; ".join(changes)


def _convert(ctx: RoundContext, keeper: LeaseKeeper) -> StageResult:
    assert ctx.ledger is not None and ctx.lock is not None
    folders, source = ctx.folders, ctx.source.id

    report = _fetch_missing(ctx, _view(ctx))
    ctx.blocks["visao"] = _view_block(report)
    if report.tampered:
        listed = ", ".join(report.tampered[:5])
        return _failure(
            ctx,
            int(exitcodes.FAILED),
            f"{len(report.tampered)} arquivos do depósito diferem do ledger: {listed}",
        )
    if report.missing:
        listed = ", ".join(report.missing[:5])
        return _failure(
            ctx,
            int(exitcodes.FAILED),
            f"{len(report.missing)} arquivos vigentes sem objeto no depósito: {listed}",
        )

    layout, schema = lake_versions()
    snapshot, converter = contract_of(ctx, layout)
    recorded = build.load_build_state(folders, source)
    decision = build.decide(recorded, report, snapshot, layout, _flags(ctx))
    build.store_request(folders, source, decision, recorded, snapshot)
    for warning in decision.warnings:
        ctx.say(f"[Aviso] {warning}")
    ctx.blocks["build"] = {
        "decisao": decision.kind,
        "motivo": decision.reason,
        "assinatura": report.signature,
        "contract_version": snapshot.conversor,
    }

    if decision.kind == "unchanged":
        if recorded is not None:
            build.record_unchanged(folders, source, recorded, report)
        build.clear_before(folders, source)
        return StageResult(0, state="pulada", reason=decision.reason)
    if decision.kind == "rebuild_pending":
        message = _pending_message(
            recorded.snapshot if recorded else None, snapshot, layout
        )
        ctx.say(f"[Aviso] {message}")
        return StageResult(
            int(exitcodes.REBUILD_PENDING),
            state="pulada",
            reason="confirmacao",
            detail=message,
            result=exitcodes.Result.CONFIRMATION_PENDING,
            stop=True,
        )

    plan = plan_build(ctx, decision, folders.lake, resuming=ctx.resumed)
    ctx.set_stage_data(
        "conversao",
        build_run_id=plan.run_id,
        build_tentativa=plan.attempt,
        build_force=plan.force,
        build_concluido=plan.closed,
        auditoria_ok=False,
    )
    ctx.blocks["build"].update(build_run_id=plan.run_id, forca=plan.force)
    if ctx.interrupted.is_set():
        number = ctx.signal_number or 15
        return StageResult(exitcodes.signal_exit(number), stop=True)

    request = BuildInput(
        source=source,
        build_run_id=plan.run_id,
        run_uid=ctx.run_uid,
        force=plan.force,
        view=report,
        snapshot=snapshot,
        schema_version=schema,
        settings=_settings(ctx),
        converter=converter,
        known_exceptions=ctx.ledger.exceptions(source),
        converters=ctx.services.converters,
    )
    result = build.run_build(ctx, request)
    if keeper.lost is not None:
        ctx.say("[Aviso] a concessão do build foi perdida durante a conversão")
        ctx.blocks["build"]["concessao_perdida"] = True
    if result.build_done:
        ctx.set_stage_data("conversao", build_concluido=True)
    publication = _publication_of(result.audit, source)
    ctx.blocks["build"]["auditoria"] = publication
    if result.status is BuildStatus.APPROVED:
        ctx.set_stage_data("conversao", auditoria_ok=True)
        build.clear_before(folders, source)
    return _result_of_build(ctx, result)


def stage_conversao(ctx: RoundContext) -> StageResult:
    """Converte a fonte: slot, concessão, visão, decisão e filho do build."""
    ledger = ctx.ledger
    assert ledger is not None and ctx.lock is not None
    # A coleta não segura slot durante horas de conversão.
    ctx.release_slot()

    def queued() -> None:
        if ctx.state is not None:
            ctx.state.estado = state.ROUND_QUEUED
            ctx.save()

    taken = ctx.take_slot(CONVERT_POOL, on_wait=queued)
    if not isinstance(taken, HeldSlot):
        ctx.say(f"[Aviso] {taken.message}")
        ctx.queue_seconds += taken.waited
        return StageResult(
            int(exitcodes.NOT_RUN),
            state="pulada",
            reason="fila",
            detail=taken.message,
            result=exitcodes.Result.SKIPPED,
            stop=True,
        )
    ctx.queue_seconds += taken.waited
    if ctx.state is not None:
        ctx.state.estado = state.ROUND_RUNNING
        ctx.save()
    try:
        ledger.open_run(
            ctx.run_uid,
            fetcher=ctx.source.id,
            command=f"quantilica runner run {ctx.source.id}",
            slug=ctx.source.id,
            log_path=str(ctx.log_path),
            details={"geracao": ctx.geracao.id if ctx.geracao else None},
        )
        ctx.ledger_run_open = True
        # A retomada pula a conversão que já terminou: só este registro diz a ela
        # que a execução aberta ainda pede fechamento.
        ctx.set_stage_data("conversao", execucao_aberta=True)

        name = LEASE_NAME.format(fonte=ctx.source.id)
        try:
            ledger.acquire_lease(
                name, ttl_seconds=LEASE_TTL, details={"run_uid": ctx.run_uid}
            )
        except LeaseHeld as error:
            holder = (error.lease or {}).get("holder", "outro dono")
            message = f"a concessão {name} está com {holder}"
            ctx.say(f"[Aviso] {message}")
            return StageResult(
                int(exitcodes.NOT_RUN),
                state="pulada",
                reason="concessao",
                detail=message,
                result=exitcodes.Result.POSTPONED,
                stop=True,
            )
        keeper = LeaseKeeper(ledger, name, LEASE_TTL, ctx.say)
        keeper.start()
        try:
            return _convert(ctx, keeper)
        finally:
            keeper.stop()
            with contextlib.suppress(Exception):
                ledger.release_lease(name)
    finally:
        ctx.release_slot()
