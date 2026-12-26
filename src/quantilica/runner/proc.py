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
from typing import Literal, NamedTuple

#: Intervalo da sondagem do ``wait4``, em segundos.
POLL_SECONDS = 0.2
#: Saída do passo que estourou o prazo (a mesma convenção do ``timeout`` do GNU).
EXIT_TIMEOUT = 124
#: Saída de um passo cuja colheita não deixou saber como terminou.
EXIT_UNKNOWN = 1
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


def start_time(pid: int, proc: Path = Path("/proc")) -> int | None:
    """Instante de início de ``pid`` (em ticks desde o boot), ou ``None`` se não existe.

    Junto com o pid identifica o processo: um pid reaproveitado tem outro início.
    """
    try:
        fields = _stat_fields((proc / str(pid) / "stat").read_text())
        if fields is None:
            return None
        return int(fields[19])
    except (OSError, ValueError, IndexError):
        return None


def _process_group(pid: int) -> int | None:
    try:
        return os.getpgid(pid)
    except (ProcessLookupError, PermissionError):
        return None


class _Tree:
    """Descendentes de um passo, guardados com o início de cada um.

    O líder pode sair antes dos netos (que passam a ser órfãos e deixam de aparecer
    como descendentes dele), então a lista é colhida enquanto o líder vive e cada sinal
    confere o início do processo: pid reaproveitado nunca recebe o sinal.
    """

    def __init__(self, root: int) -> None:
        self.root = root
        self.known: dict[int, int] = {}

    def refresh(self) -> None:
        for pid in descendants(self.root):
            started = start_time(pid)
            if started is not None:
                self.known[pid] = started

    def signal(self, sig: int, *, outside_group: int | None = None) -> None:
        """Sinaliza os descendentes vivos, poupando os de ``outside_group``."""
        for pid, started in list(self.known.items()):
            if start_time(pid) != started:
                continue
            if outside_group is not None and _process_group(pid) == outside_group:
                continue
            _signal_pid(pid, sig)


class _Reaped(NamedTuple):
    code: int
    sig: int | None
    peak_mb: float
    error: str | None = None


def _reap(pid: int) -> _Reaped | None:
    """``wait4`` sem bloquear: o resultado, ou ``None`` se o filho ainda roda."""
    try:
        got, status, usage = os.wait4(pid, os.WNOHANG)
    except ChildProcessError:
        # Alguém já colheu o filho (por exemplo, SIGCHLD ignorado): a saída real é
        # desconhecida e não pode passar por sucesso.
        return _Reaped(
            EXIT_UNKNOWN, None, 0.0, "o filho foi colhido sem que se soubesse a saída"
        )
    if got == 0:
        return None
    code, sig = _decode(status)
    return _Reaped(code, sig, usage.ru_maxrss / 1024.0)


def _terminate(
    pid: int,
    graceful: Literal["group", "leader"],
    grace_seconds: float,
    poll: float,
    sleep: Callable[[float], None],
    clock: Callable[[], float],
) -> _Reaped:
    """Encerra o passo conforme o modo, com os descendentes que saíram do grupo."""
    pgid = pid  # start_new_session faz o filho líder do próprio grupo
    tree = _Tree(pid)
    tree.refresh()
    if graceful == "group":
        _signal_group(pgid, signal.SIGTERM)
        _signal_group(
            pgid, signal.SIGCONT
        )  # um passo congelado só vê o TERM descongelado
        tree.signal(signal.SIGTERM, outside_group=pgid)
        tree.signal(signal.SIGCONT, outside_group=pgid)
    else:
        _signal_pid(pid, signal.SIGTERM)
        _signal_pid(pid, signal.SIGCONT)
    limit = clock() + grace_seconds
    result = _reap(pid)
    while result is None and clock() < limit:
        sleep(poll)
        tree.refresh()
        result = _reap(pid)
    if result is None:
        tree.refresh()
        _signal_group(pgid, signal.SIGKILL)
        tree.signal(signal.SIGKILL)
        while result is None:
            sleep(0.01)
            result = _reap(pid)
    # o líder já saiu: quem sobrou no grupo ou fora dele não tem mais dono
    _signal_group(pgid, signal.SIGKILL)
    tree.signal(signal.SIGKILL)
    return result


class StepHandle:
    """Um passo em curso, iniciado por ``start_step``.

    ``wait`` olha o prazo e as marcas como ``run_step`` e devolve o resultado, ou
    ``None`` se o ``timeout`` acabou antes. ``terminate`` encerra o passo (``SIGTERM``,
    espera, ``SIGKILL``) e devolve o resultado. Os dois podem ser chamados de novo
    depois do fim e devolvem o mesmo resultado. Use de uma thread só.
    """

    def __init__(
        self,
        *,
        name: str,
        child: subprocess.Popen[bytes] | None,
        start: float,
        log_path: Path | None,
        graceful: Literal["group", "leader"],
        grace_seconds: float,
        deadline: Deadline | None,
        interrupted: threading.Event | None,
        abort: threading.Event | None,
        tracker: StepTracker | None,
        poll: float,
        sleep: Callable[[float], None],
        clock: Callable[[], float],
        outcome: StepOutcome | None = None,
    ) -> None:
        self.name = name
        self._child = child
        self._start = start
        self._log_path = log_path
        self._graceful: Literal["group", "leader"] = graceful
        self._grace = grace_seconds
        self._deadline = deadline
        self._interrupted = interrupted
        self._abort = abort
        self._tracker = tracker
        self._poll = poll
        self._sleep = sleep
        self._clock = clock
        self._outcome = outcome

    @property
    def pid(self) -> int | None:
        """Pid do filho; ``None`` se o passo nem chegou a iniciar."""
        return self._child.pid if self._child is not None else None

    @property
    def pgid(self) -> int | None:
        """Grupo do filho (o filho é o líder do próprio grupo)."""
        return self.pid

    @property
    def outcome(self) -> StepOutcome | None:
        """O resultado, se o passo já terminou."""
        return self._outcome

    def _mark(self) -> Literal["prazo", "sinal", "aborto"] | None:
        if self._abort is not None and self._abort.is_set():
            return "aborto"
        if self._interrupted is not None and self._interrupted.is_set():
            return "sinal"
        if self._deadline is not None and self._deadline.expired():
            return "prazo"
        return None

    def _finish(
        self,
        result: _Reaped,
        reason: Literal["prazo", "sinal", "aborto"] | None,
    ) -> StepOutcome:
        child = self._child
        assert child is not None
        child.returncode = result.code  # o wait4 já colheu o filho
        if self._tracker is not None:
            self._tracker.remove(child.pid)
        timed_out = reason == "prazo"
        self._outcome = StepOutcome(
            name=self.name,
            exit_code=EXIT_TIMEOUT if timed_out else result.code,
            signal=result.sig,
            seconds=self._clock() - self._start,
            peak_memory_mb=result.peak_mb,
            log_path=self._log_path,
            timed_out=timed_out,
            interrupted=reason == "sinal",
            aborted=reason == "aborto",
            pid=child.pid,
            error=result.error,
        )
        return self._outcome

    def wait(self, timeout: float | None = None) -> StepOutcome | None:
        """Espera o fim do passo por até ``timeout`` s (``None``: sem limite)."""
        if self._outcome is not None:
            return self._outcome
        child = self._child
        assert child is not None
        limit = None if timeout is None else self._clock() + timeout
        reason: Literal["prazo", "sinal", "aborto"] | None = None
        while True:
            result = _reap(child.pid)
            if result is not None:
                return self._finish(result, None)
            reason = self._mark()
            if reason is not None:
                break
            if limit is None:
                self._sleep(self._poll)
                continue
            left = limit - self._clock()
            if left <= 0:
                return None
            self._sleep(min(self._poll, left))
        result = _terminate(
            child.pid, self._graceful, self._grace, self._poll, self._sleep, self._clock
        )
        return self._finish(result, reason)

    def terminate(self, grace_seconds: float | None = None) -> StepOutcome:
        """Encerra o passo agora e devolve o resultado (sem marca de prazo)."""
        if self._outcome is not None:
            return self._outcome
        child = self._child
        assert child is not None
        result = _reap(child.pid)
        if result is None:
            grace = self._grace if grace_seconds is None else grace_seconds
            result = _terminate(
                child.pid, self._graceful, grace, self._poll, self._sleep, self._clock
            )
        return self._finish(result, None)


def start_step(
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
) -> StepHandle:
    """Inicia ``argv`` em grupo próprio, sem esperar, e devolve o ``StepHandle``.

    ``graceful="group"``: ``SIGTERM`` ao grupo e aos descendentes que saíram dele,
    ``grace_seconds`` de espera, ``SIGKILL`` a todos. ``graceful="leader"``: ``SIGTERM``
    só ao líder, ``grace_seconds`` e ``SIGKILL`` ao grupo e aos descendentes (para quem
    trata o sinal e encerra os próprios filhos). Prazo esgotado dá 124. ``tracker``
    registra o passo para o vigia do disco; ``pausable=False`` o deixa fora do
    congelamento. ``env`` substitui o ambiente do processo e ``env_extra`` é somado por
    cima. Passo que não pôde iniciar (programa ausente, prazo já esgotado, rodada já
    interrompida) devolve um handle já terminado, sem pid.
    """
    start = clock()

    def finished(outcome: StepOutcome) -> StepHandle:
        return StepHandle(
            name=name, child=None, start=start, log_path=log_path,
            graceful=graceful, grace_seconds=grace_seconds, deadline=deadline,
            interrupted=interrupted, abort=abort, tracker=tracker, poll=poll,
            sleep=sleep, clock=clock, outcome=outcome,
        )  # fmt: skip

    if deadline is not None and deadline.expired():
        return finished(
            StepOutcome(name, EXIT_TIMEOUT, None, 0.0, 0.0, log_path, timed_out=True)
        )
    if interrupted is not None and interrupted.is_set():
        return finished(
            StepOutcome(
                name, EXIT_INTERRUPTED, None, 0.0, 0.0, log_path, interrupted=True
            )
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
                else EXIT_NOT_EXECUTABLE
            )
            return finished(
                StepOutcome(
                    name, code, None, clock() - start, 0.0, log_path, error=str(exc)
                )
            )
    finally:
        if log_file is not None:
            log_file.close()
    if tracker is not None:
        tracker.add(ActiveStep(child.pid, name, pausable, deadline))
    return StepHandle(
        name=name, child=child, start=start, log_path=log_path, graceful=graceful,
        grace_seconds=grace_seconds, deadline=deadline, interrupted=interrupted,
        abort=abort, tracker=tracker, poll=poll, sleep=sleep, clock=clock,
    )  # fmt: skip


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
    """Executa ``argv`` como ``start_step`` e espera o fim, olhando prazo e marcas."""
    handle = start_step(
        argv, name=name, env=env, env_extra=env_extra, cwd=cwd, pausable=pausable,
        graceful=graceful, grace_seconds=grace_seconds, deadline=deadline,
        interrupted=interrupted, abort=abort, tracker=tracker, log_path=log_path,
        poll=poll, sleep=sleep, clock=clock,
    )  # fmt: skip
    outcome = handle.wait(None)
    assert outcome is not None
    return outcome
