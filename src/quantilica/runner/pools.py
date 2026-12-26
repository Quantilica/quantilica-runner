"""Slots de pool: quantas rodadas pesadas de cada classe cabem na máquina.

Cada pool (``heavy-io``, ``cpu-analysis``, ``network-light``) tem ``n`` arquivos
``slot_<i>.lock`` em ``travas/pools/<pool>/``. Tomar um slot é um ``flock`` exclusivo
e não bloqueante; sem slot livre, espera em passos fixos até o limite. Os slots são
por máquina e o kernel os solta quando o processo morre.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Self

from quantilica.runner.paths import Folders

#: Intervalo entre as voltas pelos slots, em segundos.
POLL_SECONDS = 2.0


@dataclass(frozen=True)
class Timeout:
    """Nenhum slot ficou livre dentro de ``max_wait``; a rodada sai como ``fila``."""

    pool: str
    waited: float

    @property
    def message(self) -> str:
        return f"sem slot livre no pool {self.pool} após {self.waited:.0f}s"


class HeldSlot:
    """Um slot tomado. ``waited`` é o tempo de fila, para ``queue_seconds``."""

    def __init__(self, fd: int, pool: str, number: int, waited: float) -> None:
        self._fd: int | None = fd
        self.pool = pool
        self.number = number
        self.waited = waited

    @property
    def held(self) -> bool:
        return self._fd is not None

    def release(self) -> None:
        """Solta o slot. Repetir não faz nada."""
        if self._fd is None:
            return
        fd, self._fd = self._fd, None
        with contextlib.suppress(OSError):
            os.close(fd)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


class PoolSlots:
    """Os slots de um pool. ``sleep`` e ``clock`` são injetáveis para os testes."""

    def __init__(
        self,
        folders: Folders,
        pool: str,
        slots: int,
        max_wait: float,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        poll: float = POLL_SECONDS,
    ) -> None:
        if slots < 1:
            raise ValueError(f"o pool {pool} precisa de ao menos 1 slot, veio {slots}")
        self.folders = folders
        self.pool = pool
        self.slots = slots
        self.max_wait = max_wait
        self._sleep = sleep
        self._clock = clock
        self._poll = poll

    def _try_once(self, waited: float) -> HeldSlot | None:
        for number in range(self.slots):
            path = self.folders.pool_slot(self.pool, number)
            path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                os.close(fd)
                continue
            except BaseException:
                os.close(fd)
                raise
            return HeldSlot(fd, self.pool, number, waited)
        return None

    def acquire(self, on_wait: Callable[[], None] | None = None) -> HeldSlot | Timeout:
        """Toma o primeiro slot livre ou espera até ``max_wait``.

        ``on_wait`` é chamado uma vez, na primeira volta sem slot (a rodada o usa
        para marcar o estado ``fila``).
        """
        start = self._clock()
        notified = False
        while True:
            waited = self._clock() - start
            held = self._try_once(waited)
            if held is not None:
                return held
            if waited >= self.max_wait:
                return Timeout(self.pool, waited)
            if not notified and on_wait is not None:
                notified = True
                on_wait()
            self._sleep(min(self._poll, self.max_wait - waited))
