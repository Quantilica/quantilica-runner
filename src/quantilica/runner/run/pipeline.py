"""A máquina de etapas: ordem fixa, estado gravado a cada transição, sinais e retomada.

As etapas de preparo, trava, disco e resumo moram em ``stages_prepare``. As de coleta e
de conversão são módulos à parte, carregados por nome na hora de rodar:

* ``stages_collect``: ``stage_coleta`` e ``stage_registro``;
* ``stages_convert``: ``stage_conversao``.

``Services.stages`` troca qualquer etapa por outra, por nome.
"""

from __future__ import annotations

import importlib
import signal
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any, cast

from quantilica.runner.config import ConfigError, RunnerConfig
from quantilica.runner.paths import Folders
from quantilica.runner.run import RunOptions, exitcodes
from quantilica.runner.run.context import RoundContext, Services, StageResult
from quantilica.runner.run.stages_prepare import (
    format_failure,
    stage_disco,
    stage_preparo,
    stage_resumo,
    stage_trava,
)
from quantilica.runner.run.state import RESUMABLE
from quantilica.runner.sources import resolve_source

Stage = Callable[[RoundContext], StageResult]

#: ``(etapa, papel exigido)`` na ordem de execução; o resumo roda sempre, ao fim.
ORDER: tuple[tuple[str, str | None], ...] = (
    ("preparo", None),
    ("trava", None),
    ("disco", None),
    ("coleta", "coletar"),
    ("registro", "coletar"),
    ("conversao", "converter"),
    ("publicacao", "publicar"),
)
BUILTIN: dict[str, Stage] = {
    "preparo": stage_preparo,
    "trava": stage_trava,
    "disco": stage_disco,
    "resumo": stage_resumo,
}
#: Módulo e função das etapas que ficam em módulos à parte.
EXTERNAL: dict[str, tuple[str, str]] = {
    "coleta": ("stages_collect", "stage_coleta"),
    "registro": ("stages_collect", "stage_registro"),
    "conversao": ("stages_convert", "stage_conversao"),
}
EXTERNAL_MODULES = tuple(dict.fromkeys(module for module, _ in EXTERNAL.values()))
KNOWN_EXITS = frozenset(int(code) for code in exitcodes.ExitCode)


def resolve_stage(ctx: RoundContext, name: str) -> Stage | None:
    """A função da etapa: a injetada, a embutida ou a do módulo carregado por nome."""
    override = (ctx.services.stages or {}).get(name)
    if override is not None:
        return override
    if name in BUILTIN:
        return BUILTIN[name]
    module_name, attribute = EXTERNAL[name]
    qualified = f"{__package__}.{module_name}"
    try:
        module = importlib.import_module(qualified)
    except ModuleNotFoundError as error:
        if error.name == qualified:
            return None
        raise
    found = getattr(module, attribute, None)
    return cast(Stage, found) if callable(found) else None


def _now_text(ctx: RoundContext) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ctx.services.clock()))


def _known(code: int) -> int:
    return code if code in KNOWN_EXITS else int(exitcodes.FAILED)


def _merge(ctx: RoundContext, result: StageResult) -> None:
    """O código final é o primeiro que não é 0; o 3 (parcial) cede a qualquer outro."""
    code = _known(result.exit_code)
    if code == 0:
        if result.result is not None and ctx.exit_code == 0:
            ctx.result = result.result
        return
    current = ctx.exit_code
    if current == 0 or (current == int(exitcodes.PARTIAL) and code != current):
        ctx.exit_code = code
        ctx.result = result.result
        ctx.detail = result.detail
        if result.signal is not None:
            ctx.signal = result.signal


def _interrupt(ctx: RoundContext) -> None:
    number = ctx.signal_number or int(signal.SIGTERM)
    ctx.signal = number
    ctx.exit_code = exitcodes.signal_exit(number)
    ctx.result = exitcodes.Result.INTERRUPTED
    ctx.detail = "interrompida por sinal"


def _disk_abort(ctx: RoundContext) -> bool:
    watchdog = ctx.watchdog
    if watchdog is None or not watchdog.aborted_by_disk:
        return False
    ctx.exit_code = int(exitcodes.NOT_RUN)
    ctx.result = exitcodes.Result.POSTPONED
    ctx.detail = "aborto_disco"
    ctx.say("[Aviso] rodada abortada: o disco ficou abaixo do piso por tempo demais")
    return True


def _record(ctx: RoundContext, name: str, result: StageResult, started: float) -> None:
    record = ctx.records.setdefault(name, {})
    record.update(
        estado=result.stage_state,
        fim=_now_text(ctx),
        segundos=round(ctx.services.monotonic() - started, 3),
        exit=result.exit_code,
    )
    if result.reason:
        record["motivo"] = result.reason
    if result.detail:
        record["detalhe"] = result.detail
    if result.data:
        record.setdefault("dados", {}).update(result.data)
    ctx.save()


def _execute(ctx: RoundContext, name: str) -> StageResult:
    """Roda uma etapa com o estado gravado na entrada e na saída."""
    started = ctx.services.monotonic()
    ctx.records[name] = {
        **(
            {"dados": ctx.records[name]["dados"]}
            if "dados" in ctx.records.get(name, {})
            else {}
        ),
        "estado": "executando",
        "inicio": _now_text(ctx),
    }
    ctx.save()
    function = resolve_stage(ctx, name)
    try:
        if function is None:
            result = StageResult(
                int(exitcodes.CONFIG),
                detail=f"a etapa {name} não está instalada nesta versão do runner",
                stop=True,
            )
            ctx.say(f"[Erro] {result.detail}")
        else:
            result = function(ctx)
    except KeyboardInterrupt:
        ctx.signal_number = ctx.signal_number or int(signal.SIGINT)
        ctx.interrupted.set()
        result = StageResult(exitcodes.SIGINT, detail="interrompida", stop=True)
    except Exception as error:
        code = getattr(error, "exit_code", None)
        ctx.say(f"[Erro] etapa {name}: {error}")
        ctx.say(format_failure(error))
        result = StageResult(
            code if isinstance(code, int) else int(exitcodes.FAILED),
            detail=str(error),
            stop=True,
        )
    _record(ctx, name, result, started)
    return result


def run_pipeline(ctx: RoundContext) -> None:
    """Percorre as etapas; o ``resumo`` roda sempre, mesmo com falha ou sinal."""
    stopped = False
    for name, role in ORDER:
        if stopped:
            break
        if ctx.interrupted.is_set():
            _interrupt(ctx)
            break
        if name == "publicacao":
            ctx.records[name] = {"estado": "pulada", "motivo": "sem publicador"}
            continue
        if role is not None and role not in ctx.roles:
            ctx.records[name] = {
                "estado": "pulada",
                "motivo": f"o papel não inclui {role}",
            }
            continue
        if (
            ctx.resumed
            and name in RESUMABLE
            and ctx.previous_records.get(name, {}).get("estado") == "ok"
        ):
            ctx.records[name] = dict(ctx.previous_records[name])
            if name == "conversao" and ctx.records[name].get("dados", {}).get(
                "execucao_aberta"
            ):
                ctx.ledger_run_open = True
            continue
        result = _execute(ctx, name)
        _merge(ctx, result)
        if result.silent:
            ctx.silent = True
        if _disk_abort(ctx):
            stopped = True
        elif ctx.interrupted.is_set():
            _interrupt(ctx)
            stopped = True
        elif result.stops:
            stopped = True
    summary_stage = BUILTIN["resumo"]
    started = ctx.services.monotonic()
    ctx.records["resumo"] = {"estado": "executando", "inicio": _now_text(ctx)}
    try:
        override = (ctx.services.stages or {}).get("resumo", summary_stage)
        override(ctx)
    except Exception as error:
        ctx.say(f"[Erro] etapa resumo: {error}")
        ctx.say(format_failure(error))
    ctx.records["resumo"].update(
        estado="ok", segundos=round(ctx.services.monotonic() - started, 3)
    )


def _install_signals(ctx: RoundContext) -> Callable[[], None]:
    """``SIGINT``, ``SIGTERM`` e ``SIGHUP`` só marcam; quem age é o passo em espera."""
    if (
        not ctx.services.install_signals
        or threading.current_thread() is not threading.main_thread()
    ):
        return lambda: None
    previous: dict[int, Any] = {}

    def handler(number: int, _frame: object) -> None:
        if ctx.signal_number is None:
            ctx.signal_number = number
        ctx.interrupted.set()

    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        previous[number] = signal.signal(number, handler)

    def restore() -> None:
        for number, old in previous.items():
            signal.signal(number, old)

    return restore


def run_round(
    cfg: RunnerConfig,
    fonte: str,
    *,
    services: Services | None = None,
    opts: RunOptions | None = None,
) -> exitcodes.ExitCode:
    """Uma rodada de ``fonte``; devolve o código de saída."""
    services = services or Services()
    opts = opts or RunOptions()
    try:
        source = resolve_source(fonte)
        if source.id not in cfg.fontes:
            raise ConfigError(f"a fonte {source.id!r} não está no runner.toml")
    except ConfigError as error:
        (services.echo or _stderr)(f"[Erro] {error}")
        return exitcodes.CONFIG
    ctx = RoundContext(
        cfg,
        source,
        Folders.from_config(cfg),
        opts,
        services,
        run_uid=str(uuid.uuid4()),
    )
    restore = _install_signals(ctx)
    try:
        run_pipeline(ctx)
    finally:
        try:
            ctx.close()
        finally:
            restore()
    return exitcodes.ExitCode(_known(ctx.exit_code))


def _stderr(message: str) -> None:
    import sys

    sys.stderr.write(message.rstrip("\n") + "\n")
