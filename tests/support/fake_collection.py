"""Coleta de mentira: implementa ``Collection`` com saídas roteirizadas.

Cada método consome, em ordem, a lista de saídas do seu nome (a última se repete);
uma saída pode ser um resultado ou uma função ``(ctx) -> resultado``. Os pontos que
importam ficam num diário de chamadas (em memória e, se pedido, num arquivo). A
queda mata o processo com ``SIGKILL``: o código de produção não tem gancho de teste e
o kernel solta as travas, como numa queda de verdade.
"""

from __future__ import annotations

import os
import signal
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from quantilica.runner.collection import (
    FetchResult,
    FromPlan,
    Full,
    RegisterResult,
    StepResult,
    SyncMode,
    SyncResult,
)
from quantilica.runner.ledgerapi import CurrentVersion
from quantilica.runner.proc import StepHandle, StepTracker, start_step

#: O registro concorrente de mentira: roda até a marca de parada aparecer.
_STREAM_CODE = (
    "import os, time\n"
    "while not os.path.exists(os.environ['FAKE_STREAM_STOP']):\n"
    "    time.sleep(0.05)\n"
)

Scripted = Any  # resultado ou ``Callable[[ctx], resultado]``


@dataclass(frozen=True)
class FakeHandle:
    pgid: int | None = None
    step: StepHandle | None = None
    stop_file: Path | None = None


class FakeLock:
    """Só o que a rodada usa da trava: o ``pgid`` do registro concorrente."""

    def __init__(self) -> None:
        self.stream_pgid: int | None = None
        self.history: list[int | None] = []

    def set_stream_pgid(self, pgid: int | None) -> None:
        self.stream_pgid = pgid
        self.history.append(pgid)


@dataclass
class FakeContext:
    """Contexto mínimo para dirigir uma coleta."""

    source: Any
    lock: FakeLock = field(default_factory=FakeLock)
    ledger: Any = None
    folders: Any = None
    deposit: Any = None
    scratch: Path | None = None
    tracker: StepTracker = field(default_factory=StepTracker)
    handles: list[StepHandle] = field(default_factory=list)

    def start_step(
        self,
        argv: Sequence[str],
        *,
        name: str,
        env_extra: Mapping[str, str] | None = None,
        pausable: bool = False,
    ) -> StepHandle:
        """O ``start_step`` da rodada: passo real em grupo próprio e rastreado."""
        handle = start_step(
            argv,
            name=name,
            env_extra=env_extra,
            pausable=pausable,
            tracker=self.tracker,
            grace_seconds=5.0,
            poll=0.05,
        )
        self.handles.append(handle)
        return handle

    def close(self) -> None:
        """Encerra os passos que o teste deixou rodando."""
        for handle in self.handles:
            handle.terminate(1.0)


@dataclass(frozen=True)
class FakeSource:
    id: str


class FakeCollection:
    def __init__(
        self,
        *,
        streams_during_sync: bool = False,
        script: Mapping[str, Sequence[Scripted]] | None = None,
        crash_after: str | None = None,
        journal: Path | None = None,
        pgid: int | None = 4242,
        spawn: bool = False,
    ) -> None:
        self.streams_during_sync = streams_during_sync
        self.script = {k: list(v) for k, v in (script or {}).items()}
        self.crash_after = crash_after
        self.journal = journal
        self.pgid = pgid
        #: ``True``: o registro concorrente é um passo real iniciado por ``ctx.start_step``.
        self.spawn = spawn
        self.calls: list[str] = []
        self.counts: dict[str, int] = {}
        self.downloaded = 0

    # --- infraestrutura ----------------------------------------------------

    def _record(self, name: str) -> None:
        self.calls.append(name)
        self.counts[name] = self.counts.get(name, 0) + 1
        if self.journal is not None:
            with self.journal.open("a", encoding="utf-8") as fh:
                fh.write(name + "\n")
                fh.flush()
                os.fsync(fh.fileno())

    def _next(self, name: str, default: Any, ctx: Any = None) -> Any:
        queue = self.script.get(name)
        out = default
        if queue:
            out = queue.pop(0) if len(queue) > 1 else queue[0]
        return out(ctx) if callable(out) else out

    def _after(self, name: str) -> None:
        if self.crash_after == name:
            os.kill(os.getpid(), signal.SIGKILL)

    # --- Collection --------------------------------------------------------

    def check(self, ctx: Any, *, out: Path) -> StepResult:
        self._record("check")
        result = self._next("check", StepResult(0), ctx)
        if result.exit_code == 0:
            out.write_text("[]\n", encoding="utf-8")
        self._after("check")
        return result

    def plan(self, ctx: Any, *, raw_plan: Path, plan: Path) -> StepResult:
        self._record("plan")
        result = self._next("plan", StepResult(0), ctx)
        if result.exit_code == 0:
            plan.write_text(raw_plan.read_text(encoding="utf-8"), encoding="utf-8")
        self._after("plan")
        return result

    def start_registration(self, ctx: Any) -> FakeHandle:
        if not self.streams_during_sync:
            raise AssertionError("start_registration sem streams_during_sync")
        self._record("start_registration")
        default = FakeHandle(self.pgid)
        if self.spawn:
            assert ctx.scratch is not None, "spawn precisa de ctx.scratch"
            stop = ctx.scratch / "parar-registro"
            stop.unlink(missing_ok=True)
            step = ctx.start_step(
                [sys.executable, "-c", _STREAM_CODE],
                name="ingest-stream",
                env_extra={"FAKE_STREAM_STOP": str(stop)},
            )
            default = FakeHandle(step.pgid, step, stop)
        handle = self._next("start_registration", default, ctx)
        self._after("start_registration")
        return handle

    def sync(self, ctx: Any, mode: SyncMode) -> SyncResult:
        assert isinstance(mode, (Full, FromPlan))
        self._record("sync")
        result = self._next("sync", SyncResult(0, total=1, succeeded=1), ctx)
        self.downloaded += result.succeeded
        self._after("sync")
        return result

    def finish_registration(self, handle: Any, *, drain_seconds: int) -> RegisterResult:
        if not self.streams_during_sync:
            raise AssertionError("finish_registration sem streams_during_sync")
        self._record("finish_registration")
        drained = 0
        if getattr(handle, "step", None) is not None:
            handle.stop_file.write_text("parar", encoding="utf-8")
            outcome = handle.step.wait(drain_seconds)
            if outcome is None:  # o dreno estourou: encerra o que sobrou
                outcome = handle.step.terminate()
            drained = outcome.exit_code
        result = self._next(
            "finish_registration",
            RegisterResult(drained, registered=self.downloaded),
        )
        self._after("finish_registration")
        return result

    def register(self, ctx: Any) -> RegisterResult:
        if self.streams_during_sync:
            raise AssertionError("register com streams_during_sync")
        self._record("register")
        result = self._next(
            "register", RegisterResult(0, registered=self.downloaded), ctx
        )
        self._after("register")
        return result

    def send_replica(self, ctx: Any) -> StepResult:
        self._record("send_replica")
        result = self._next("send_replica", StepResult(0), ctx)
        self._after("send_replica")
        return result

    def fetch_missing(self, ctx: Any, missing: Sequence[CurrentVersion]) -> FetchResult:
        self._record("fetch_missing")
        result = self._next("fetch_missing", FetchResult(0, fetched=len(missing)), ctx)
        self._after("fetch_missing")
        return result


@dataclass
class RoundOutcome:
    exit_code: int
    sync: SyncResult
    registered: RegisterResult


def drive_round(
    collection: FakeCollection | Any,
    ctx: FakeContext,
    *,
    workdir: Path,
    mode: SyncMode | None = None,
) -> RoundOutcome:
    """A ordem das chamadas que o ``run`` faz: o modelo contra o qual o contrato vale.

    Com registro concorrente: iniciar (e gravar o ``pgid`` na trava), ``check``,
    ``plan``, ``sync`` e drenar, inclusive quando o ``sync`` falha ou quando ``check``,
    ``plan`` ou ``sync`` levantam. O ``pgid`` só sai da trava depois de um dreno que
    deu certo: se o dreno falha, fica para a recuperação de órfã. Sem registro
    concorrente: ``check``, ``plan``, ``sync`` e ``register``.
    """
    handle = None
    if collection.streams_during_sync:
        handle = collection.start_registration(ctx)
        ctx.lock.set_stream_pgid(handle.pgid)
    try:
        raw, plan = workdir / "plano-bruto.json", workdir / "plano.json"
        collection.check(ctx, out=raw)
        collection.plan(ctx, raw_plan=raw, plan=plan)
        synced = collection.sync(ctx, mode or Full())
    except BaseException as error:
        if handle is not None:
            try:
                collection.finish_registration(handle, drain_seconds=600)
            except Exception:
                # o dreno falhou: o pgid fica na trava e o erro da rodada é o que sobe
                raise error from None
            ctx.lock.set_stream_pgid(None)
        raise
    if handle is not None:
        registered = collection.finish_registration(handle, drain_seconds=600)
        ctx.lock.set_stream_pgid(None)
    else:
        registered = collection.register(ctx)
    exit_code = synced.exit_code or registered.exit_code
    return RoundOutcome(exit_code, synced, registered)


def make_fake(cfg: Any, source: Any) -> FakeCollection:
    """Fábrica no formato da entrada de ``quantilica.runner.collection``."""
    return FakeCollection()


def drive_in_child(collection: FakeCollection, *, source: str, workdir: str) -> None:
    """Alvo de ``run_in_child.py``: uma rodada inteira com a coleta dada."""
    drive_round(collection, FakeContext(FakeSource(source)), workdir=Path(workdir))
