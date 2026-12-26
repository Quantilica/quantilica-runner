"""Etapas de coleta e de registro da rodada.

``stage_coleta`` roda o ``check``, o plano contra o ledger e o ``sync``;
``stage_registro`` registra o que foi baixado. Com ``streams_during_sync`` o registro
corre junto do ``sync``: a coleta o inicia antes do ``check`` e grava o grupo dele na
trava da fonte, e o registro o drena no fim, mesmo quando o ``sync`` falhou. O handle
fica guardado por rodada, fora do contexto, porque a retomada não o tem: se a coleta
já estava ``ok`` e o registro não, o registro é iniciado de novo e drenado em seguida
(a coleta registra o que está em disco, e o reenvio é idempotente).

A ordem das chamadas é a de ``tests/support/fake_collection.py::drive_round``.
"""

from __future__ import annotations

import shutil
import weakref
from pathlib import Path
from typing import Any, cast

from quantilica.runner.collection import (
    Collection,
    FromPlan,
    Full,
    RegisterResult,
    RegistrationHandle,
    StepResult,
    SyncMode,
    SyncResult,
)
from quantilica.runner.collection import RoundContext as CollectionContext
from quantilica.runner.run import exitcodes
from quantilica.runner.run.context import RoundContext, StageResult
from quantilica.runner.run.summary import collection_block
from quantilica.runner.units import STREAM_DRAIN_SECONDS

#: Repetições do ``check`` além da primeira, e a espera entre elas.
CHECK_RETRIES = 1
CHECK_WAIT_SECONDS = 20
#: Capacidades da geração sem as quais o plano não se aplica.
PLAN_CAPABILITIES = ("check_out", "sync_from_plan", "sync_force")

_HANDLES: weakref.WeakKeyDictionary[RoundContext, RegistrationHandle] = (
    weakref.WeakKeyDictionary()
)


def view(ctx: RoundContext) -> CollectionContext:
    """A rodada como a coleta a enxerga (a trava e o ledger já estão tomados)."""
    return cast(CollectionContext, ctx)


def _timeout() -> int:
    return int(exitcodes.TIMEOUT)


def _halted(ctx: RoundContext) -> bool:
    """Sinal ou aborto de disco: a rodada não segue, mas o registro ainda drena."""
    return ctx.interrupted.is_set() or ctx.abort.is_set()


def _out_of_time(ctx: RoundContext, step: str) -> bool:
    if not ctx.deadline.expired():
        return False
    ctx.say(f"[Aviso] prazo da coleta esgotado antes de {step}")
    return True


def _nonempty(path: Path) -> bool:
    try:
        return path.stat().st_size > 0
    except OSError:
        return False


def plan_blocker(ctx: RoundContext) -> str | None:
    """Por que a coleta vai direto ao ``sync`` completo; ``None`` se o plano vale."""
    mode = ctx.opts.plano or ctx.source_config.plano
    if mode == "desligado":
        return "plano desligado"
    if ctx.source.plano_excluido:
        return "fonte fora do modo de plano"
    missing = [n for n in PLAN_CAPABILITIES if not getattr(ctx.capabilities, n)]
    if missing:
        return "a geração não aceita: " + ", ".join(missing)
    return None


def _degrade(ctx: RoundContext, step: str, code: int, target: str) -> None:
    line = f"Modo de plano degradado: {step} exit={code} -> {target}"
    ctx.say(f"[Aviso] {line}")
    ctx.degradations.append(line)
    ctx.set_stage_data("coleta", degradacoes=list(ctx.degradations))


def _wait(ctx: RoundContext, seconds: int) -> None:
    """Espera em passos de 1 s para sair logo com um sinal."""
    for _ in range(seconds):
        if _halted(ctx):
            return
        ctx.services.sleep(1.0)


def _plan(
    ctx: RoundContext, collection: Collection, raw: Path, plan: Path
) -> tuple[SyncMode | None, StepResult | None]:
    """O modo do ``sync`` e, se a coleta deve parar antes dele, o resultado."""
    last_code = 0
    for attempt in range(1 + CHECK_RETRIES):
        raw.unlink(missing_ok=True)
        if _out_of_time(ctx, "check"):
            return None, StepResult(_timeout(), "prazo esgotado antes do check")
        checked = collection.check(view(ctx), out=raw)
        if _halted(ctx):
            return None, checked
        if checked.exit_code == _timeout():
            return None, checked  # um sync completo só estenderia o job
        if checked.exit_code == 0 and _nonempty(raw):
            break
        last_code = checked.exit_code
        if attempt < CHECK_RETRIES:
            ctx.say(f"[Aviso] check exit={last_code}; nova tentativa")
            _wait(ctx, CHECK_WAIT_SECONDS)
    else:
        _degrade(ctx, "check", last_code, "sync completo")
        return Full(), None

    if _out_of_time(ctx, "plan"):
        return None, StepResult(_timeout(), "prazo esgotado antes do plan")
    planned = collection.plan(view(ctx), raw_plan=raw, plan=plan)
    if _halted(ctx):
        return None, planned
    if planned.exit_code == _timeout():
        return None, planned
    if planned.exit_code == 1:
        _degrade(ctx, "plan", 1, "sync completo")
        return Full(), None
    if planned.exit_code != 0 or not _nonempty(plan):
        _degrade(ctx, "plan", planned.exit_code, "sync do plano bruto")
        return FromPlan(raw, force=False), None
    return FromPlan(plan, force=True), None


def _record_sync(ctx: RoundContext, synced: SyncResult) -> None:
    ctx.blocks["coleta"] = collection_block(
        total=synced.total,
        ok=synced.succeeded,
        falhas=synced.failed,
        bytes=synced.bytes_downloaded,
        erros=synced.errors,
    )


def _collect(
    ctx: RoundContext, collection: Collection, raw: Path, plan: Path
) -> StageResult:
    mode: SyncMode | None = Full()
    blocker = plan_blocker(ctx)
    if blocker is None:
        mode, early = _plan(ctx, collection, raw, plan)
        if mode is None:
            assert early is not None
            return StageResult(
                early.exit_code or int(exitcodes.FAILED),
                detail=early.detail,
                stop=True if _halted(ctx) else False,
            )
    else:
        ctx.say(f"[Aviso] sync completo: {blocker}")
    ctx.plan_mode = "plano" if isinstance(mode, FromPlan) else "completo"
    extra: dict[str, Any] = {"modo": ctx.plan_mode}
    if isinstance(mode, FromPlan):
        extra.update(plano_bruto=str(raw), plano=str(mode.plan))
    ctx.set_stage_data("coleta", **extra)
    if _out_of_time(ctx, "sync"):
        synced = SyncResult(_timeout(), "prazo esgotado antes do sync")
    else:
        synced = collection.sync(view(ctx), mode)
    _record_sync(ctx, synced)
    code = synced.exit_code
    # Falha da coleta não corta o registro: ele ainda drena o que foi baixado.
    stop: bool | None = True if _halted(ctx) else (None if code in (0, 3) else False)
    return StageResult(code, detail=synced.detail, stop=stop)


def _start_registration(
    ctx: RoundContext, collection: Collection
) -> RegistrationHandle:
    handle = collection.start_registration(view(ctx))
    _HANDLES[ctx] = handle
    assert ctx.lock is not None
    if handle.pgid is not None:
        ctx.lock.set_stream_pgid(handle.pgid)
    return handle


def _drain(ctx: RoundContext, collection: Collection) -> RegisterResult:
    """``finish_registration`` e, só se o dreno deu certo, o ``pgid`` sai da trava."""
    handle = _HANDLES.pop(ctx, None)
    if handle is None:
        handle = _start_registration(ctx, collection)
        _HANDLES.pop(ctx, None)
    result = collection.finish_registration(handle, drain_seconds=STREAM_DRAIN_SECONDS)
    assert ctx.lock is not None
    ctx.lock.set_stream_pgid(None)
    return result


def _record_registration(ctx: RoundContext, result: RegisterResult) -> dict[str, Any]:
    deposit = result.data.get("deposito", {}) if result.data else {}
    block = {
        "registrados": result.registered,
        "reobservados": result.reobserved,
        "pulados": result.skipped,
        "deposito": dict(deposit) if isinstance(deposit, dict) else {},
    }
    ctx.blocks["registro"] = block
    return block


def _clean_plan(ctx: RoundContext, folder: Path) -> None:
    if not ctx.opts.manter_plano:
        shutil.rmtree(folder, ignore_errors=True)


def stage_coleta(ctx: RoundContext) -> StageResult:
    """``check``, plano com degradações e ``sync`` sob um prazo único."""
    collection = ctx.collection
    assert collection is not None and ctx.lock is not None
    # Coleta refeita pode trazer arquivos novos: o registro anterior não vale mais.
    ctx.previous_records.pop("registro", None)
    folder = ctx.folders.rounds(ctx.source.id) / "plano"
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True, exist_ok=True)
    streaming = collection.streams_during_sync
    if streaming:
        _start_registration(ctx, collection)
    try:
        result = _collect(ctx, collection, folder / "bruto.json", folder / "plano.json")
    except BaseException as error:
        if streaming:
            try:
                _record_registration(ctx, _drain(ctx, collection))
            except Exception:
                # O dreno falhou: o pgid fica na trava e o erro da rodada é o que sobe.
                raise error from None
        raise
    finally:
        _clean_plan(ctx, folder)
    if streaming and _halted(ctx):
        # Sinal ou aborto de disco: o registro não vai rodar; drena aqui.
        drained = _drain(ctx, collection)
        _record_registration(ctx, drained)
        if result.exit_code == 0 and drained.exit_code != 0:
            return StageResult(drained.exit_code, detail=drained.detail, stop=True)
    return result


def stage_registro(ctx: RoundContext) -> StageResult:
    """Drena o registro concorrente ou registra o que foi baixado; envia a réplica."""
    collection = ctx.collection
    assert collection is not None and ctx.lock is not None
    if collection.streams_during_sync:
        registered = _drain(ctx, collection)
    else:
        registered = collection.register(view(ctx))
    block = _record_registration(ctx, registered)
    if registered.exit_code != 0:
        return StageResult(
            registered.exit_code, detail=registered.detail, data=block, stop=True
        )
    if ctx.cfg.replica.destino and not _halted(ctx):
        sent = collection.send_replica(view(ctx))
        if sent.exit_code != 0:
            return StageResult(
                sent.exit_code, detail=sent.detail or "envio da réplica", data=block
            )
    # A coleta que falhou deixa o registro drenar, mas não deixa a conversão gravar
    # o estado do build sobre ela: só o código 3 (parcial) segue adiante.
    failed = ctx.exit_code not in (0, int(exitcodes.PARTIAL))
    return StageResult(0, data=block, stop=True if failed else None)
