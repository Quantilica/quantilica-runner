"""Processo e prazo: passo filho em grupo próprio, prazo que desconta pausa, árvore.

``run_step`` executa um filho em grupo de processos próprio, sem bloquear: sonda
``wait4`` a cada 0,2 s para olhar o prazo, a marca de interrupção e a de aborto. Assim
o ``Ctrl-C`` do terminal não o atinge e só quem chama decide encerrá-lo. Nunca se manda
sinal ao grupo do próprio runner.
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

#: Intervalo da sondagem do ``wait4``, em segundos.
POLL_SECONDS = 0.2
#: Saída do passo que estourou o prazo (a mesma convenção do ``timeout`` do GNU).
EXIT_TIMEOUT = 124
#: Saída do passo que nem chegou a iniciar porque o programa não existe.
EXIT_NOT_FOUND = 127
#: Saída do passo que nem chegou a iniciar porque o programa não é executável.
EXIT_NOT_EXECUTABLE = 126
#: Saída do passo que não iniciou porque a rodada já foi interrompida.
EXIT_INTERRUPTED = 130
#: Espera padrão entre o ``SIGTERM`` e o ``SIGKILL`` do modo ``group``.
DEFAULT_GRACE_SECONDS = 10.0


class Deadline:
    """Prazo de um passo que não conta o tempo em que esteve pausado.

    ``total`` ``None`` é sem limite. ``pausar`` e ``retomar`` são idempotentes e podem
    ser chamados de outra thread (o vigia do disco).
    """

    def __init__(
        self, total: float | None, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self.total = total
        self._clock = clock
        self._lock = threading.Lock()
        self._start = clock()
        self._paused_since: float | None = None
        self._paused_total = 0.0

    def _elapsed(self) -> float:
        now = self._paused_since if self._paused_since is not None else self._clock()
        return now - self._start - self._paused_total

    @property
    def paused(self) -> bool:
        return self._paused_since is not None

    def elapsed(self) -> float:
        """Tempo gasto, sem o tempo de pausa."""
        with self._lock:
            return self._elapsed()

    def restante(self) -> float | None:
        """Segundos que faltam (nunca negativo), ou ``None`` sem limite."""
        if self.total is None:
            return None
        with self._lock:
            return max(0.0, self.total - self._elapsed())

    def expired(self) -> bool:
        left = self.restante()
        return left is not None and left <= 0.0

    def pausar(self) -> None:
        with self._lock:
            if self._paused_since is None:
                self._paused_since = self._clock()

    def retomar(self) -> None:
        with self._lock:
            if self._paused_since is not None:
                self._paused_total += self._clock() - self._paused_since
                self._paused_since = None


def _stat_fields(text: str) -> list[str] | None:
    end = text.rfind(")")
    if end < 0:
        return None
    return text[end + 1 :].split()


def descendants(pid: int, proc: Path = Path("/proc")) -> list[int]:
    """Todos os descendentes de ``pid``, achados em ``/proc/*/stat`` pelo ``ppid``.

    Não depende de grupo nem de sessão: um filho que chamou ``setsid`` aparece do
    mesmo jeito. O próprio ``pid`` não entra. A ordem é a da busca em largura.
    """
    children: dict[int, list[int]] = {}
    try:
        entries = os.listdir(proc)
    except OSError:
        return []
    for entry in entries:
        if not entry.isdigit():
            continue
        try:
            fields = _stat_fields((proc / entry / "stat").read_text())
            if fields is None:
                continue
            parent = int(fields[1])
        except (OSError, ValueError, IndexError):
            continue
        children.setdefault(parent, []).append(int(entry))
    found: list[int] = []
    seen = {pid}
    queue = [pid]
    while queue:
        current = queue.pop(0)
        for child in children.get(current, []):
            if child not in seen:
                seen.add(child)
                found.append(child)
                queue.append(child)
    return found


@dataclass
class ActiveStep:
    """Um passo em curso, como o vigia do disco o enxerga."""

    pid: int
    name: str
    pausable: bool
    deadline: Deadline | None = None


class StepTracker:
    """Os passos em curso. Quem executa registra; o vigia do disco lê."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._steps: dict[int, ActiveStep] = {}

    def add(self, step: ActiveStep) -> None:
        with self._lock:
            self._steps[step.pid] = step

    def remove(self, pid: int) -> None:
        with self._lock:
            self._steps.pop(pid, None)

    def active(self) -> list[ActiveStep]:
        with self._lock:
            return list(self._steps.values())


@dataclass(frozen=True)
class StepOutcome:
    """Resultado de um passo.

    ``exit_code`` é o do filho; morto por sinal vale ``128 + sinal`` e ``signal``
    guarda o número. ``timed_out`` força 124. ``interrupted`` e ``aborted`` dizem qual
    marca encerrou o passo (sinal do usuário ou aborto do vigia do disco).
    """

    name: str
    exit_code: int
    signal: int | None
    seconds: float
    peak_memory_mb: float
    log_path: Path | None
    timed_out: bool = False
    interrupted: bool = False
    aborted: bool = False
    pid: int | None = None
    error: str | None = None


def _signal_group(pgid: int, sig: int) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pgid, sig)


def _signal_pid(pid: int, sig: int) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.kill(pid, sig)


def _decode(status: int) -> tuple[int, int | None]:
    code = os.waitstatus_to_exitcode(status)
    if code < 0:
        return 128 - code, -code
    return code, None


def run_step(
    argv: Sequence[str],
    *,
    name: str,
    env: Mapping[str, str] | None = None,
    env_extra: Mapping[str, str] | None = None,
    cwd: Path | None = None,
    pausable: bool = True,
    graceful: Literal["group", "leader"] = "group",
    grace_seconds: float = DEFAULT_GRACE_SECONDS,
    deadline: Deadline | None = None,
    interrupted: threading.Event | None = None,
    abort: threading.Event | None = None,
    tracker: StepTracker | None = None,
    log_path: Path | None = None,
    poll: float = POLL_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> StepOutcome:
    """Executa ``argv`` em grupo próprio e espera, olhando prazo e marcas.

    ``graceful="group"``: ``SIGTERM`` ao grupo, ``grace_seconds`` de espera, ``SIGKILL``
    ao grupo. ``graceful="leader"``: ``SIGTERM`` só ao líder, ``grace_seconds`` e
    ``SIGKILL`` ao grupo (para quem trata o sinal e encerra os próprios filhos).
    Prazo esgotado dá 124. ``tracker`` registra o passo para o vigia do disco;
    ``pausable=False`` o deixa fora do congelamento. ``env`` substitui o ambiente do
    processo e ``env_extra`` é somado por cima.
    """
    start = clock()
    if deadline is not None and deadline.expired():
        return StepOutcome(name, EXIT_TIMEOUT, None, 0.0, 0.0, log_path, timed_out=True)
    if interrupted is not None and interrupted.is_set():
        return StepOutcome(
            name, EXIT_INTERRUPTED, None, 0.0, 0.0, log_path, interrupted=True
        )
    full_env = dict(os.environ if env is None else env)
    full_env.update(env_extra or {})
    log_file = None
    try:
        if log_path is not None:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            log_file = open(log_path, "ab")  # noqa: SIM115
        try:
            child = subprocess.Popen(
                list(argv),
                env=full_env,
                cwd=cwd,
                stdin=subprocess.DEVNULL,
                stdout=log_file if log_file is not None else subprocess.DEVNULL,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                close_fds=True,
            )
        except OSError as exc:
            code = (
                EXIT_NOT_FOUND
                if isinstance(exc, FileNotFoundError)
                else (EXIT_NOT_EXECUTABLE)
            )
            return StepOutcome(
                name, code, None, clock() - start, 0.0, log_path, error=str(exc)
            )
    finally:
        if log_file is not None:
            log_file.close()
    pid = child.pid
    if tracker is not None:
        tracker.add(ActiveStep(pid, name, pausable, deadline))
    try:
        return _supervise(
            child, name, start, log_path, graceful, grace_seconds, deadline,
            interrupted, abort, poll, sleep, clock,
        )  # fmt: skip
    finally:
        if tracker is not None:
            tracker.remove(pid)


def _reap(pid: int) -> tuple[int, int | None, float] | None:
    """``wait4`` sem bloquear: ``(status, rusage)`` ou ``None`` se ainda roda."""
    try:
        got, status, usage = os.wait4(pid, os.WNOHANG)
    except ChildProcessError:
        return 0, None, 0.0
    if got == 0:
        return None
    code, sig = _decode(status)
    return code, sig, usage.ru_maxrss / 1024.0


def _supervise(
    child: subprocess.Popen[bytes],
    name: str,
    start: float,
    log_path: Path | None,
    graceful: Literal["group", "leader"],
    grace_seconds: float,
    deadline: Deadline | None,
    interrupted: threading.Event | None,
    abort: threading.Event | None,
    poll: float,
    sleep: Callable[[float], None],
    clock: Callable[[], float],
) -> StepOutcome:
    pid = child.pid
    reason: Literal["prazo", "sinal", "aborto"] | None = None
    while True:
        result = _reap(pid)
        if result is not None:
            break
        if abort is not None and abort.is_set():
            reason = "aborto"
        elif interrupted is not None and interrupted.is_set():
            reason = "sinal"
        elif deadline is not None and deadline.expired():
            reason = "prazo"
        if reason is not None:
            break
        sleep(poll)
    if result is None:
        result = _terminate(pid, graceful, grace_seconds, poll, sleep, clock)
    code, sig, peak = result
    child.returncode = code  # o wait4 já colheu o filho; o Popen não o espera de novo
    timed_out = reason == "prazo"
    return StepOutcome(
        name=name,
        exit_code=EXIT_TIMEOUT if timed_out else code,
        signal=sig,
        seconds=clock() - start,
        peak_memory_mb=peak,
        log_path=log_path,
        timed_out=timed_out,
        interrupted=reason == "sinal",
        aborted=reason == "aborto",
        pid=pid,
    )


def _terminate(
    pid: int,
    graceful: Literal["group", "leader"],
    grace_seconds: float,
    poll: float,
    sleep: Callable[[float], None],
    clock: Callable[[], float],
) -> tuple[int, int | None, float]:
    """Encerra o passo conforme o modo e devolve ``(exit, sinal, pico)``."""
    pgid = pid  # start_new_session faz o filho líder do próprio grupo
    if graceful == "group":
        _signal_group(pgid, signal.SIGTERM)
        _signal_group(
            pgid, signal.SIGCONT
        )  # um passo congelado só vê o TERM descongelado
    else:
        _signal_pid(pid, signal.SIGTERM)
        _signal_pid(pid, signal.SIGCONT)
    limit = clock() + grace_seconds
    result = _reap(pid)
    while result is None and clock() < limit:
        sleep(poll)
        result = _reap(pid)
    if result is None:
        _signal_group(pgid, signal.SIGKILL)
        while result is None:
            sleep(0.01)
            result = _reap(pid)
    # o líder já saiu: quem sobrou no grupo não tem mais dono
    _signal_group(pgid, signal.SIGKILL)
    return result
