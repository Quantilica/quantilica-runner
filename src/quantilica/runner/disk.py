"""Disco: a porta de largada e o vigia que congela a árvore quando o espaço acaba.

Os dois recebem a medida (``free_fn``) e o relógio por injeção, e descontam o tempo
parado do prazo do passo (``Deadline.pausar``/``retomar``).
"""

from __future__ import annotations

import contextlib
import os
import shutil
import signal
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from quantilica.runner.durations import format_size
from quantilica.runner.proc import ActiveStep, Deadline, StepTracker, descendants

#: Intervalo, em segundos, entre as conferências da largada que espera o disco.
LAUNCH_STEP_SECONDS = 15.0

FreeFn = Callable[[Path], int | None]


def free_bytes(path: Path) -> int | None:
    """Bytes livres no sistema de arquivos de ``path``, ou ``None`` sem medida."""
    try:
        return shutil.disk_usage(path).free
    except OSError:
        return None


@dataclass(frozen=True)
class DiskLimits:
    """Limites em bytes e segundos, os mesmos de ``LimitesConfig``."""

    aviso: int = 12_000_000_000
    pausa: int = 6_000_000_000
    retomada: int = 18_000_000_000
    intervalo: float = 15.0
    pausa_max: float = 3600.0


def apaga_local_error(apaga_local: bool, streams_during_sync: bool) -> str | None:
    """Mensagem de recusa quando ``apaga_local`` não tem registro concorrente.

    Sem registro durante o ``sync`` nada libera espaço enquanto ele roda, e o vigia
    congelaria o fetcher até a pausa máxima. ``None`` quando a combinação vale.
    """
    if apaga_local and not streams_during_sync:
        return (
            "limites.apaga_local = true exige uma coleta que registre durante o sync: "
            "sem registro concorrente nada libera espaço e o vigia congelaria o "
            "fetcher até a pausa máxima; use apaga_local = false"
        )
    return None


@dataclass(frozen=True)
class Proceed:
    """A largada segue. ``warning`` leva o aviso de espaço baixo, se houver."""

    free: int | None = None
    warning: str | None = None


@dataclass(frozen=True)
class Postpone:
    """A rodada não larga: sai 75 com ``adiada: disco``."""

    reason: str
    free: int
    pausa: int
    waited: float = 0.0


class LaunchGate:
    """Porta de largada: recusa (ou espera) quando o disco está abaixo da pausa."""

    def __init__(
        self,
        limits: DiskLimits,
        *,
        apaga_local: bool = False,
        free_fn: FreeFn = free_bytes,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        step: float = LAUNCH_STEP_SECONDS,
    ) -> None:
        self.limits = limits
        self.apaga_local = apaga_local
        self._free = free_fn
        self._clock = clock
        self._sleep = sleep
        self._step = step

    def check(
        self,
        path: Path,
        *,
        deadline: Deadline | None = None,
        interrupted: threading.Event | None = None,
    ) -> Proceed | Postpone:
        """Confere ``path`` (pasta do bruto). Pasta inexistente ou sem medida segue."""
        if not path.exists():
            return Proceed()
        free = self._free(path)
        if free is None:
            return Proceed()
        lim = self.limits
        if free < lim.pausa:
            if not self.apaga_local:
                return Postpone(self._reason(free), free, lim.pausa)
            return self._wait(path, free, deadline, interrupted)
        return self._proceed(free)

    def _reason(self, free: int) -> str:
        return (
            f"espaço livre {format_size(free)} abaixo do piso "
            f"{format_size(self.limits.pausa)}"
        )

    def _proceed(self, free: int) -> Proceed:
        lim = self.limits
        if free < lim.aviso:
            return Proceed(
                free,
                f"[Aviso] espaço livre {format_size(free)} abaixo do aviso "
                f"{format_size(lim.aviso)}",
            )
        return Proceed(free)

    def _wait(
        self,
        path: Path,
        free: int,
        deadline: Deadline | None,
        interrupted: threading.Event | None,
    ) -> Proceed | Postpone:
        lim = self.limits
        start = self._clock()
        if deadline is not None:
            deadline.pausar()
        try:
            while free < lim.retomada:
                waited = self._clock() - start
                stopped = interrupted is not None and interrupted.is_set()
                if waited >= lim.pausa_max or stopped:
                    return Postpone(self._reason(free), free, lim.pausa, waited)
                self._sleep(min(self._step, lim.pausa_max - waited))
                measured = self._free(path)
                if measured is None:
                    return Proceed()
                free = measured
        finally:
            if deadline is not None:
                deadline.retomar()
        return self._proceed(free)


class DiskWatchdog:
    """Congela a árvore de descendentes dos passos quando o disco acaba.

    Abaixo do aviso envia ``SIGSTOP`` ao passo e a cada descendente (por ``/proc``, sem
    depender de grupo ou sessão) e repete a cada ciclo para pegar processos novos.
    Passos ``pausable=False`` ficam de fora. Ao alcançar a retomada envia ``SIGCONT``.
    Pausa contínua de ``pausa_max`` acorda tudo e levanta ``abort`` (a rodada sai 75
    com ``aborto_disco``). Sem medida com a árvore congelada, retoma e anota o motivo
    em ``notes``. ``tick`` faz um ciclo e é o que os testes chamam; ``start``
    roda ``tick`` numa thread a cada ``intervalo``.
    """

    def __init__(
        self,
        path: Path,
        tracker: StepTracker,
        limits: DiskLimits,
        *,
        abort: threading.Event | None = None,
        free_fn: FreeFn = free_bytes,
        clock: Callable[[], float] = time.monotonic,
        kill: Callable[[int, int], None] = os.kill,
        list_descendants: Callable[[int], list[int]] = descendants,
    ) -> None:
        self.path = path
        self.tracker = tracker
        self.limits = limits
        self.abort = abort if abort is not None else threading.Event()
        self._free = free_fn
        self._clock = clock
        self._kill = kill
        self._descendants = list_descendants
        self._lock = threading.Lock()
        self._frozen: set[int] = set()
        self._paused: dict[int, Deadline] = {}
        self._since: float | None = None
        #: Tempo já passado congelado em pausas encerradas: a cota é a soma delas.
        self._paused_total = 0.0
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self.aborted_by_disk = False
        #: Motivos de retomadas que não vieram de espaço recuperado.
        self.notes: list[str] = []

    @property
    def frozen(self) -> bool:
        return self._since is not None

    def _signal(self, pid: int, sig: int) -> None:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            self._kill(pid, sig)

    def _freeze(self, step: ActiveStep) -> None:
        self._signal(step.pid, signal.SIGSTOP)
        self._frozen.add(step.pid)
        for child in self._descendants(step.pid):
            self._signal(child, signal.SIGSTOP)
            self._frozen.add(child)
        if step.deadline is not None:
            step.deadline.pausar()
            self._paused[step.pid] = step.deadline

    def _resume(self) -> None:
        for pid in sorted(self._frozen):
            self._signal(pid, signal.SIGCONT)
        self._frozen.clear()
        for deadline in self._paused.values():
            deadline.retomar()
        self._paused.clear()
        if self._since is not None:
            self._paused_total += self._clock() - self._since
        self._since = None

    def release(self) -> None:
        """Retoma tudo o que foi congelado (ao receber sinal e ao encerrar)."""
        with self._lock:
            self._resume()

    def tick(self) -> None:
        """Um ciclo: mede o disco e congela, mantém, retoma ou aborta."""
        free = self._free(self.path)
        if free is None:
            # Sem medida não há como saber se o disco voltou nem por quanto tempo
            # esperar: com a árvore congelada, o seguro é retomá-la e devolver o prazo.
            with self._lock:
                if self._since is not None:
                    self._resume()
                    self.notes.append(
                        "[Aviso] sem medida do espaço livre com a árvore congelada: "
                        "retomada"
                    )
            return
        with self._lock:
            lim = self.limits
            if self._since is not None:
                if free >= lim.retomada:
                    self._resume()
                    return
                spent = self._paused_total + self._clock() - self._since
                if spent >= lim.pausa_max:
                    self._resume()
                    self.aborted_by_disk = True
                    self.abort.set()
                    return
            elif free >= lim.aviso:
                return
            else:
                if self._paused_total >= lim.pausa_max:
                    self.aborted_by_disk = True
                    self.abort.set()
                    return
                self._since = self._clock()
            for step in self.tracker.active():
                if step.pausable:
                    self._freeze(step)

    def start(self) -> None:
        """Inicia a thread do vigia (``daemon``)."""
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._loop, name="disk-watchdog", daemon=True
        )
        self._thread.start()

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.tick()
            self._stop.wait(self.limits.intervalo)

    def stop(self) -> None:
        """Para a thread e retoma o que estava congelado."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None
        self.release()
