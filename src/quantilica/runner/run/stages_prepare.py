"""Etapas de abertura e de fechamento da rodada: preparo, trava, disco e resumo."""

from __future__ import annotations

import contextlib
import os
import subprocess
import sys
import traceback
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import quantilica.runner
from quantilica.runner import units
from quantilica.runner.collection import (
    CollectionUnavailable,
    load_collection,
    require_collection,
)
from quantilica.runner.config import ConfigError, default_config_path
from quantilica.runner.deposit import Deposit, Recurso
from quantilica.runner.disk import (
    DiskLimits,
    DiskWatchdog,
    LaunchGate,
    Postpone,
    apaga_local_error,
)
from quantilica.runner.failure import (
    RetryCounter,
    RetryPolicy,
    SystemdScheduler,
    classify,
    origin_day,
    read_log_tail,
    repeat_unit_name,
    utc_today,
)
from quantilica.runner.generations.current import (
    GenerationError,
    check_python,
    read_generation,
    resolve_current,
)
from quantilica.runner.ledgerapi import EmbeddedLedgerAccess
from quantilica.runner.locks import Busy, RoundLock, SourceLock
from quantilica.runner.paths import (
    describe_mount,
    ensure_folders,
    probe_source_links,
    sweep_stale_probes,
)
from quantilica.runner.pools import HeldSlot
from quantilica.runner.run import exitcodes, state, summary
from quantilica.runner.run.context import (
    DEFAULT_POOL,
    REEXEC_ENV,
    RoundContext,
    StageResult,
)

#: Minutos em que um disparo do temporizador logo depois do fim de uma rodada é barrado.
STACKED_GUARD_MINUTES = 10
#: Variável que o systemd define quando o início veio do temporizador.
TRIGGER_UNIT_ENV = "TRIGGER_UNIT"
NETWORK_FILESYSTEMS = ("nfs", "nfs4", "cifs", "smb3", "smbfs")
CONFIG_ENV = "QUANTILICA_RUNNER_CONFIG"


def _skipped(reason: str, detail: str, result: exitcodes.Result) -> StageResult:
    return StageResult(
        0 if result is exitcodes.Result.SKIPPED else int(exitcodes.NOT_RUN),
        state="pulada",
        reason=reason,
        detail=detail,
        result=result,
        stop=True,
    )


def _refused(ctx: RoundContext, exit_code: int, message: str) -> StageResult:
    ctx.say(f"[Erro] {message}")
    return StageResult(exit_code, detail=message, stop=True)


def stacked_guard(ctx: RoundContext) -> str | None:
    """Mensagem de recusa se um disparo do temporizador veio logo depois do fim."""
    if not ctx.environ.get(TRIGGER_UNIT_ENV):
        return None
    try:
        last = float(
            ctx.folders.last_end(ctx.source.id).read_text(encoding="utf-8").strip()
        )
    except (OSError, ValueError):
        return None
    age = ctx.services.clock() - last
    if 0 <= age < STACKED_GUARD_MINUTES * 60:
        return (
            f"a rodada anterior terminou há {int(age // 60)} min; "
            f"disparo empilhado ignorado (limite de {STACKED_GUARD_MINUTES} min)"
        )
    return None


def _reexec_argv(ctx: RoundContext, executable: Path) -> list[str]:
    opts = ctx.opts
    argv = [str(executable), "runner", "run", ctx.source.id]
    if opts.config_path is not None:
        argv += ["--config", str(opts.config_path)]
    if opts.reconstruir:
        argv.append("--reconstruir")
    if opts.confirmar_reconstrucao:
        argv.append("--confirmar-reconstrucao")
    if opts.plano is not None:
        argv += ["--plano", opts.plano]
    if opts.manter_plano:
        argv.append("--manter-plano")
    if opts.nao_retomar:
        argv.append("--nao-retomar")
    if opts.saida_json:
        argv.append("--json")
    return argv


def _default_reexec(argv: Sequence[str], env: Mapping[str, str]) -> int:
    code = subprocess.run(list(argv), env=dict(env), check=False).returncode
    return 128 - code if code < 0 else code


def _network_filesystem(ctx: RoundContext) -> str | None:
    kind = describe_mount(ctx.folders.travas, ctx.services.mountinfo).split(" em ")[0]
    if kind in NETWORK_FILESYSTEMS or kind.startswith("fuse"):
        return kind
    return None


def _same_generation(ctx: RoundContext, generation: Path) -> bool:
    prefix = ctx.services.prefix if ctx.services.prefix is not None else sys.prefix
    return os.path.realpath(prefix) == os.path.realpath(generation / "venv")


def stage_preparo(ctx: RoundContext) -> StageResult:
    """Confere tudo o que impede a rodada antes de tomar a trava da fonte."""
    cfg, source, folders, services = ctx.cfg, ctx.source, ctx.folders, ctx.services
    ensure_folders(folders, [source.id])

    guard = stacked_guard(ctx)
    if guard is not None:
        ctx.say(f"[Aviso] {guard}")
        return _skipped("guarda", guard, exitcodes.Result.SKIPPED)

    settings = ctx.source_config
    if source.restricao and not settings.aceite_restricao:
        return _refused(
            ctx,
            int(exitcodes.CONFIG),
            f"a fonte {source.id} tem redistribuição restrita e o runner.toml não "
            "traz aceite_restricao = true",
        )
    collection = services.collection or load_collection(cfg, source)
    ctx.collection = collection
    if "coletar" in settings.papel:
        try:
            require_collection(collection)
        except CollectionUnavailable as error:
            return _refused(ctx, int(exitcodes.CONFIG), str(error))
        refusal = apaga_local_error(
            cfg.limites.apaga_local, collection.streams_during_sync
        )
        if refusal is not None:
            return _refused(ctx, int(exitcodes.CONFIG), refusal)
    try:
        units.unit_properties(
            cfg, source.id, meminfo=services.meminfo, cpus=services.cpus or os.cpu_count
        )
    except ConfigError as error:
        return _refused(ctx, int(exitcodes.CONFIG), str(error))

    kind = _network_filesystem(ctx)
    if kind is not None:
        ctx.say(
            f"[Aviso] a pasta de travas está em um sistema de arquivos {kind}; "
            "o flock não é confiável nele"
        )

    # A trava da rodada vem antes de resolver a geração: só com ela na mão a geração
    # resolvida não muda debaixo dos pés (a atualização troca com LOCK_EX).
    held = RoundLock(
        folders, sleep=services.sleep, clock=services.monotonic
    ).acquire_shared()
    if isinstance(held, Busy):
        ctx.say(f"[Aviso] {held.message}")
        return _skipped("atualizacao", held.message, exitcodes.Result.POSTPONED)
    ctx.round_lock = held

    try:
        current = resolve_current(folders.geracoes)
        info = read_generation(current.path.parent, current.id)
    except GenerationError as error:
        return _refused(ctx, int(getattr(error, "exit_code", 78)), str(error))
    ctx.geracao = info
    ctx.capabilities = info.capabilities
    ctx.in_generation = _same_generation(ctx, current.path)

    if not ctx.in_generation and not ctx.opts.sem_geracao:
        if ctx.environ.get(REEXEC_ENV) == "1":
            return _refused(
                ctx,
                int(exitcodes.NOT_RUN),
                "a geração em uso mudou de novo durante a reexecução; "
                "tente outra vez em instantes",
            )
        held.release()
        ctx.round_lock = None
        env = ctx.env()
        env[REEXEC_ENV] = "1"
        if ctx.opts.config_path is not None:
            env[CONFIG_ENV] = str(ctx.opts.config_path)
        argv = _reexec_argv(ctx, current.path / "venv" / "bin" / "quantilica")
        ctx.say(f"[Aviso] reexecutando na geração {info.id}")
        code = (services.reexec or _default_reexec)(argv, env)
        if ctx.opts.ao_reexecutar is not None:
            ctx.opts.ao_reexecutar()
        ctx.silent = True
        return StageResult(
            code, state="pulada", reason="reexecutada", stop=True, silent=True
        )
    try:
        check_python(info, services.python_version)
    except GenerationError as error:
        return _refused(ctx, int(getattr(error, "exit_code", 1)), str(error))

    links = probe_source_links(folders, source.id, cfg.dados.recurso_deposito)
    problems = links.errors(cfg.dados.recurso_deposito)
    if problems:
        return _refused(ctx, int(exitcodes.CONFIG), "; ".join(problems))
    for note in links.notes(cfg.dados.recurso_deposito):
        ctx.say(f"[Aviso] {note}")
    sweep_stale_probes(
        [folders.raw(source.id), folders.deposit(source.id), folders.view(source.id)]
    )

    ctx.ledger = services.ledger or EmbeddedLedgerAccess.open(cfg, folders)
    ctx.deposit = Deposit(folders.bruto, cast(Recurso, cfg.dados.recurso_deposito))
    return StageResult(0)


def _pool_of(ctx: RoundContext) -> str:
    return ctx.source_config.pool or ctx.source.pool or DEFAULT_POOL


def _busy_result(ctx: RoundContext, busy: Busy) -> StageResult:
    ctx.say(f"[Aviso] {busy.message or busy.reason}")
    if busy.reason == "sobreposicao":
        return _skipped("sobreposicao", busy.message, exitcodes.Result.SKIPPED)
    if busy.reason in ("atualizacao", "rodada"):
        return _skipped(busy.reason, busy.message, exitcodes.Result.POSTPONED)
    return StageResult(
        int(exitcodes.NOT_RUN),
        state="falhou",
        reason=busy.reason,
        detail=busy.message,
        stop=True,
    )


def _adopt_run_uid(ctx: RoundContext, run_uid: str) -> None:
    """Passa a rodada a usar o ``run_uid`` da retomada, levando o log junto."""
    old = ctx.log_path
    ctx.run_uid = run_uid
    ctx.log_path = ctx.folders.logs(ctx.source.id) / f"{run_uid}.log"
    if old != ctx.log_path and old.exists():
        with ctx.log_path.open("ab") as target, old.open("rb") as source:
            target.write(source.read())
        old.unlink()


def _collection_done(ctx: RoundContext) -> bool:
    """A rodada retomada já tem coleta e registro prontos: não precisa do slot."""
    if not ctx.resumed:
        return False
    return all(
        ctx.previous_records.get(name, {}).get("estado") == "ok"
        for name in ("coleta", "registro")
    )


def stage_trava(ctx: RoundContext) -> StageResult:
    """Trava da fonte, decisão de retomada e slot do pool de coleta."""
    cfg, source, folders, services = ctx.cfg, ctx.source, ctx.folders, ctx.services
    assert ctx.geracao is not None
    lock = SourceLock(
        folders,
        source.id,
        command=f"quantilica runner run {source.id}",
        now=lambda: datetime.fromtimestamp(services.clock(), UTC),
        sleep=services.sleep,
        clock=services.monotonic,
    ).acquire()
    if isinstance(lock, Busy):
        return _busy_result(ctx, lock)
    ctx.lock = lock
    ctx.ran = True

    now = services.clock()
    digest = state.config_hash(cfg, source.id)
    path = folders.active_round(source.id)
    previous = state.load_state(path)
    decision = state.decide_resume(
        previous,
        geracao=ctx.geracao.id,
        config_hash=digest,
        now=now,
        nao_retomar=ctx.opts.nao_retomar,
    )
    if previous is not None and not decision.resume:
        ctx.say(f"[Aviso] rodada anterior descartada: {decision.reason}")
        state.discard(folders, previous, host_id=cfg.host.id, now=now)
        previous = None
    started = now
    if previous is not None and decision.resume:
        ctx.resumed = True
        _adopt_run_uid(ctx, str(previous["run_uid"]))
        started = state.parse_utc(previous.get("iniciada_em")) or now
        ctx.attempt = int(previous.get("tentativa", 1)) + 1
        ctx.previous_records = {
            k: dict(v) for k, v in previous["etapas"].items() if isinstance(v, dict)
        }
        merged = {k: dict(v) for k, v in ctx.previous_records.items()}
        merged.update(ctx.records)
        ctx.records = merged
        ctx.say(f"[Aviso] retomando a rodada {ctx.run_uid} (tentativa {ctx.attempt})")
    ctx.iniciada_em = started
    ctx.state = state.new_state(
        cfg, source.id, run_uid=ctx.run_uid, geracao=ctx.geracao.id, now=started
    )
    ctx.state.tentativa = ctx.attempt
    ctx.state.retomada_de = ctx.run_uid if ctx.resumed else None
    ctx.state.etapas = ctx.records
    ctx.save()

    ctx.pool = _pool_of(ctx)
    if "coletar" in ctx.roles and not _collection_done(ctx):

        def queued() -> None:
            assert ctx.state is not None
            ctx.state.estado = state.ROUND_QUEUED
            ctx.save()

        taken = ctx.take_slot(ctx.pool, on_wait=queued)
        if not isinstance(taken, HeldSlot):
            ctx.say(f"[Aviso] {taken.message}")
            ctx.queue_seconds = taken.waited
            return StageResult(
                int(exitcodes.NOT_RUN),
                state="pulada",
                reason="fila",
                detail=taken.message,
                result=exitcodes.Result.SKIPPED,
                stop=True,
            )
        ctx.queue_seconds = taken.waited
    ctx.state.estado = state.ROUND_RUNNING
    ctx.save()
    # O prazo da coleta parte depois da fila.
    ctx.deadline = ctx.new_deadline(cfg.source_timeout(source.id))
    return StageResult(0, data={"pool": ctx.pool, "fila_segundos": ctx.queue_seconds})


def stage_disco(ctx: RoundContext) -> StageResult:
    """Porta de largada por espaço em disco e, se vale, o vigia."""
    limits = ctx.cfg.limites
    disk = DiskLimits(
        aviso=limits.disco_aviso,
        pausa=limits.disco_pausa,
        retomada=limits.disco_retomada,
        intervalo=limits.disco_intervalo,
        pausa_max=limits.disco_pausa_max,
    )
    services = ctx.services
    gate = LaunchGate(
        disk,
        apaga_local=limits.apaga_local,
        free_fn=services.free_fn,
        clock=services.monotonic,
        sleep=services.sleep,
    )
    verdict = gate.check(
        ctx.folders.raw(ctx.source.id),
        deadline=ctx.deadline,
        interrupted=ctx.interrupted,
    )
    if isinstance(verdict, Postpone):
        ctx.say(f"[Aviso] largada adiada: {verdict.reason}")
        return StageResult(
            int(exitcodes.NOT_RUN),
            state="pulada",
            reason="disco",
            detail=verdict.reason,
            data={"livre": verdict.free, "pausa": verdict.pausa},
            result=exitcodes.Result.POSTPONED,
            stop=True,
        )
    if verdict.warning:
        ctx.say(verdict.warning)
    collection = ctx.collection
    if (
        limits.apaga_local
        and collection is not None
        and collection.streams_during_sync
        and "coletar" in ctx.roles
    ):
        ctx.watchdog = DiskWatchdog(
            ctx.folders.raw(ctx.source.id),
            ctx.tracker,
            disk,
            abort=ctx.abort,
            free_fn=services.free_fn,
            clock=services.monotonic,
        )
        if services.start_watchdog:
            ctx.watchdog.start()
    return StageResult(0)


# --- resumo --------------------------------------------------------------------


def _schedule_retry(
    ctx: RoundContext, exit_code: int, signal: int | None, klass: str
) -> dict[str, str | None]:
    """Decide e agenda a repetição; devolve o bloco ``repeticao`` do resumo."""
    services = ctx.services
    today = utc_today(services.clock())
    day = origin_day(ctx.environ, today)
    block: dict[str, str | None] = {"origem": day, "proxima": None}
    if not ctx.cfg.repeticao.ativa:
        return block
    counter = RetryCounter(ctx.folders, clock=services.monotonic, sleep=services.sleep)
    decision = RetryPolicy(ctx.cfg.repeticao).decide(
        exit_code,
        signal,
        klass,
        counter.count(ctx.source.id, day),
        generation_executable=ctx.in_generation,
    )
    if not decision.retry:
        ctx.say(f"[Aviso] sem repetição: {decision.reason}")
        return block
    number = counter.reserve(ctx.source.id, day, ctx.cfg.repeticao.max)
    if number is None:
        return block
    unit = repeat_unit_name(ctx.source.id, day, number)
    config_path = ctx.opts.config_path or default_config_path(ctx.environ)
    env = {
        CONFIG_ENV: str(config_path),
        "QUANTILICA_RUNNER_DIA_ORIGEM": day,
        "LANG": ctx.environ.get("LANG", "C.UTF-8"),
    }
    executable = ctx.folders.current_generation / "venv" / "bin" / "quantilica"
    scheduler = services.scheduler or SystemdScheduler()
    scheduled = scheduler.schedule(
        ctx.source.id,
        ctx.cfg.repeticao.apos,
        unit,
        env,
        [str(executable), "runner", "run", ctx.source.id],
        units.unit_properties(
            ctx.cfg,
            ctx.source.id,
            meminfo=services.meminfo,
            cpus=services.cpus or os.cpu_count,
        ),
    )
    if not scheduled:
        counter.release(ctx.source.id, day)
        ctx.say("[Aviso] a repetição não pôde ser agendada")
        return block
    block["proxima"] = unit
    return block


def _close_ledger_run(ctx: RoundContext, exit_code: int, seconds: float) -> None:
    if not ctx.ledger_run_open or ctx.ledger is None:
        return
    try:
        ctx.ledger.close_run(
            ctx.run_uid,
            status="success" if exit_code in (0, 3) else "failed",
            exit_code=exit_code,
            duration_s=int(seconds),
        )
    except Exception as error:
        ctx.say(f"[Aviso] não consegui fechar a execução no ledger: {error}")


def build_summary(ctx: RoundContext) -> summary.Summary:
    """O resumo da rodada, com o resultado e o código que o pipeline fixou."""
    services = ctx.services
    now = services.clock()
    exit_code = ctx.exit_code
    result = ctx.result or exitcodes.result_of(exit_code)
    stages = {
        name: {
            key: record[key]
            for key in ("estado", "segundos", "exit", "motivo", "detalhe")
            if key in record
        }
        for name, record in ctx.records.items()
    }
    peak = (
        {"pico_memoria_mb": round(ctx.peak_memory_mb, 1)} if ctx.peak_memory_mb else {}
    )
    return summary.Summary(
        run_uid=ctx.run_uid,
        fonte=ctx.source.id,
        host_id=ctx.cfg.host.id,
        geracao=ctx.geracao.id if ctx.geracao is not None else None,
        runner=quantilica.runner.__version__,
        papeis=list(ctx.roles),
        resultado=str(result),
        exit_code=exit_code,
        sinal=ctx.signal,
        iniciada_em=summary.utc_text(ctx.iniciada_em),
        terminada_em=summary.utc_text(now),
        fila_segundos=round(ctx.queue_seconds, 3),
        duracao_segundos=round(services.monotonic() - ctx.started_mono, 3),
        pool=ctx.pool if ctx.ran else None,
        modo_de_plano=ctx.plan_mode,
        retomada=ctx.resumed,
        tentativa=ctx.attempt,
        etapas=stages,
        coleta=ctx.blocks.get("coleta"),
        registro=ctx.blocks.get("registro"),
        visao=ctx.blocks.get("visao"),
        build=ctx.blocks.get("build"),
        recursos=peak,
        degradacoes=list(ctx.degradations),
    )


def stage_resumo(ctx: RoundContext) -> StageResult:
    """Fecha a execução no ledger, grava o resumo e o histórico e decide a repetição."""
    if ctx.silent:
        return StageResult(0, state="pulada", reason="outro processo")
    services = ctx.services
    folders = ctx.folders
    watchdog = ctx.watchdog
    if watchdog is not None:
        watchdog.release()
        for note in watchdog.notes:
            ctx.say(note)
    ctx.records.setdefault("resumo", {})["estado"] = "ok"
    data = build_summary(ctx)
    _close_ledger_run(ctx, data.exit_code, data.duracao_segundos)
    signal = ctx.signal
    klass: str | None = None
    if data.exit_code != 0:
        found = classify(data.exit_code, signal, read_log_tail(ctx.log_path))
        klass = str(found)
        data.classe = klass
        data.repeticao = _schedule_retry(ctx, data.exit_code, signal, klass)
    else:
        data.repeticao = {
            "origem": origin_day(ctx.environ, utc_today(services.clock())),
            "proxima": None,
        }
    keep_state = data.resultado == str(exitcodes.Result.INTERRUPTED) or (
        ctx.resumed
        and data.resultado
        in (
            str(exitcodes.Result.POSTPONED),
            str(exitcodes.Result.SKIPPED),
        )
        and data.exit_code != 0
    )
    summary.finish_log(folders, data, ctx.log_path if ctx.log_path.exists() else None)
    summary.record(folders, data, now=services.clock())
    summary.apply_retention(folders, [ctx.source.id], now=services.clock())
    if ctx.cfg.repeticao.ativa:
        with contextlib.suppress(OSError):
            RetryCounter(folders).purge(utc_today(services.clock()))
    if ctx.ran:
        _finish_state(ctx, keep_state)
        folders.last_end(ctx.source.id).write_text(
            f"{services.clock():.0f}\n", encoding="utf-8"
        )
    return StageResult(0)


def _finish_state(ctx: RoundContext, keep: bool) -> None:
    """Apaga o ``ativa.json`` de uma rodada concluída; mantém o de uma interrompida."""
    path = ctx.folders.active_round(ctx.source.id)
    if keep and ctx.state is not None:
        ctx.state.estado = state.ROUND_INTERRUPTED
        ctx.save()
        return
    with contextlib.suppress(OSError):
        path.unlink()


def format_failure(error: BaseException) -> str:
    """Texto de uma exceção inesperada de etapa, para o log."""
    return "".join(traceback.format_exception(error)).rstrip()
