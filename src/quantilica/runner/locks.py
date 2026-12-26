"""Travas do runner: por fonte, da rodada e a barreira de atualização.

Todas são ``flock`` em arquivos de ``travas/``; o kernel solta a trava quando o
processo morre, então nenhuma delas fica presa por uma queda.

* ``SourceLock``: uma trava exclusiva por fonte, com um ``.meta`` ao lado que diz
  quem a segura. O ``.meta`` é informação, não parte da exclusão: a exclusão é só o
  ``flock`` no ``.lock``, e qualquer outra ferramenta que o tome a respeita.
* ``RoundLock``: ``rodada.lock`` compartilhado entre as rodadas e exclusivo para a
  troca de geração, com ``atualizando.lock`` como barreira para novas rodadas.

Ninguém recebe sinal sem prova. O dono de uma trava ocupada é achado pelo inode
(``/proc/locks``) ou pelo ``pid`` do ``.meta`` e só vale se ``/proc/<pid>/fd`` tem um
descritor para o mesmo arquivo. O dispositivo que ``/proc/locks`` mostra não serve
de comparação: em alguns sistemas de arquivos ele difere do ``st_dev``.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import secrets
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, Self

from quantilica.runner.paths import Folders

META_VERSION = 1
#: Espera de ``SIGTERM`` a ``SIGKILL`` no grupo de um ``ingest stream`` órfão.
ORPHAN_TERM_WAIT = 10.0
#: Palavras que a linha de comando de um processo do stream precisa ter.
STREAM_MARKERS = ("quantilica", "ingest")
#: Quanto tempo a rodada espera por um ``update`` que segura ``rodada.lock``.
ROUND_LOCK_WAIT = 30.0
#: Passo da espera do ``update --esperar`` pelas rodadas em curso.
UPDATE_STEP = 5.0
#: Quanto a atualização insiste na barreira: uma rodada só a segura por um instante.
BARRIER_WAIT = 1.0
#: Passo da insistência na barreira.
BARRIER_STEP = 0.1

BusyReason = Literal["sobreposicao", "indeterminada", "orfa", "atualizacao", "rodada"]
KillOutcome = Literal["morto", "ausente", "recusado", "outro_grupo"]


class LockNotHeld(RuntimeError):
    """Operação que exige a trava da fonte, chamada sem ela."""


@dataclass(frozen=True)
class Busy:
    """A trava não foi tomada. ``reason`` diz por quê; o chamador decide a saída."""

    reason: BusyReason
    pid: int | None = None
    since: str | None = None
    message: str = ""


@dataclass(frozen=True)
class SourceMeta:
    """O que o ``.meta`` diz sobre quem segura a trava da fonte."""

    pid: int
    starttime: int
    pgid: int
    run_uid: str
    started_at: str
    command: str
    stream_pgid: int | None = None
    version: int = META_VERSION

    def to_json(self) -> str:
        return json.dumps(
            {
                "versao": self.version,
                "pid": self.pid,
                "starttime": self.starttime,
                "pgid": self.pgid,
                "run_uid": self.run_uid,
                "iniciada_em": self.started_at,
                "comando": self.command,
                "stream_pgid": self.stream_pgid,
            },
            ensure_ascii=False,
        )

    @classmethod
    def from_json(cls, text: str) -> SourceMeta | None:
        """Lê o ``.meta``; texto estragado ou incompleto vale como ausente."""
        try:
            data = json.loads(text)
            stream = data.get("stream_pgid")
            if stream is not None and not _is_int(stream):
                stream = None
            ints = (data["pid"], data["starttime"], data["pgid"])
            if not all(_is_int(v) for v in ints):
                return None
            return cls(
                pid=data["pid"],
                starttime=data["starttime"],
                pgid=data["pgid"],
                run_uid=str(data["run_uid"]),
                started_at=str(data.get("iniciada_em", "")),
                command=str(data.get("comando", "")),
                stream_pgid=stream,
                version=int(data.get("versao", META_VERSION)),
            )
        except (ValueError, KeyError, TypeError, AttributeError):
            return None


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


# --- /proc ---------------------------------------------------------------------


def _parse_stat(text: str) -> list[str] | None:
    """Campos de ``/proc/<pid>/stat`` a partir do estado (campo 3)."""
    end = text.rfind(")")
    if end < 0:
        return None
    return text[end + 1 :].split()


def process_starttime(pid: int, proc: Path = Path("/proc")) -> int | None:
    """Campo 22 de ``/proc/<pid>/stat`` (tiques desde o boot), ou ``None``."""
    try:
        fields = _parse_stat((proc / str(pid) / "stat").read_text())
        if fields is None:
            return None
        return int(fields[19])
    except (OSError, ValueError, IndexError):
        return None


def process_state(pid: int, proc: Path = Path("/proc")) -> str | None:
    """Letra do estado em ``/proc/<pid>/status`` (``R``, ``S``, ``T``, ``Z``...)."""
    try:
        for line in (proc / str(pid) / "status").read_text().splitlines():
            if line.startswith("State:"):
                return line.split(":", 1)[1].strip()[:1]
    except OSError:
        return None
    return None


def is_same_process(pid: int, starttime: int, proc: Path = Path("/proc")) -> bool:
    """O processo existe, está vivo (não é zumbi) e tem este ``starttime``."""
    if process_starttime(pid, proc) != starttime:
        return False
    return process_state(pid, proc) not in (None, "Z", "X")


def read_proc_locks(path: Path = Path("/proc/locks")) -> list[tuple[int, int]]:
    """``(pid, inode)`` das linhas ``FLOCK`` de ``/proc/locks``.

    O terceiro componente de ``major:minor:inode`` é o que vale; o dispositivo é
    ignorado de propósito.
    """
    try:
        text = path.read_text()
    except OSError:
        return []
    found: list[tuple[int, int]] = []
    for line in text.splitlines():
        parts = line.split()
        if "FLOCK" not in parts:
            continue
        try:
            index = parts.index("FLOCK")
            pid = int(parts[index + 3])
            inode = int(parts[index + 4].split(":")[-1])
        except (ValueError, IndexError):
            continue
        found.append((pid, inode))
    return found


def holds_file(pid: int, target: os.stat_result, proc: Path = Path("/proc")) -> bool:
    """``/proc/<pid>/fd`` tem um descritor para o arquivo ``target``.

    A comparação é de ``(st_dev, st_ino)`` pelo ``os.stat``, que segue o link: as
    duas medidas vêm do ``stat`` e coincidem em qualquer sistema de arquivos.
    """
    fd_dir = proc / str(pid) / "fd"
    try:
        entries = list(fd_dir.iterdir())
    except OSError:
        return False
    for entry in entries:
        try:
            other = os.stat(entry)
        except OSError:
            continue
        if (other.st_dev, other.st_ino) == (target.st_dev, target.st_ino):
            return True
    return False


def _read_cmdline(pid: int, proc: Path) -> str:
    try:
        raw = (proc / str(pid) / "cmdline").read_bytes()
    except OSError:
        return ""
    return raw.replace(b"\0", b" ").decode("utf-8", "replace")


def group_members(pgid: int, proc: Path = Path("/proc")) -> list[int]:
    """Processos vivos (sem zumbis) do grupo ``pgid``."""
    members: list[int] = []
    try:
        entries = list(proc.iterdir())
    except OSError:
        return members
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            fields = _parse_stat((entry / "stat").read_text())
        except OSError:
            continue
        if fields is None or len(fields) < 3:
            continue
        if fields[0] in ("Z", "X"):
            continue
        try:
            if int(fields[2]) == pgid:
                members.append(int(entry.name))
        except ValueError:
            continue
    return members


def kill_orphan_group(
    pgid: object,
    *,
    term_wait: float = ORPHAN_TERM_WAIT,
    own_pgid: int | None = None,
    proc: Path = Path("/proc"),
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    killpg: Callable[[int, int], None] = os.killpg,
) -> KillOutcome:
    """Encerra o grupo de um ``ingest stream`` que sobreviveu ao dono da trava.

    Recusa ``pgid`` que não seja inteiro maior que 1 e o grupo do próprio processo.
    Só age se o grupo existe e algum processo dele tem, na linha de comando, as
    palavras de ``STREAM_MARKERS``: o PGID pode ter sido reutilizado por outra coisa.
    ``SIGTERM``, espera até ``term_wait`` e ``SIGKILL``.
    """
    if not _is_int(pgid) or not isinstance(pgid, int) or pgid <= 1:
        return "recusado"
    if pgid == (own_pgid if own_pgid is not None else os.getpgrp()):
        return "recusado"
    members = group_members(pgid, proc)
    if not members:
        return "ausente"
    if not any(
        all(word in _read_cmdline(pid, proc) for word in STREAM_MARKERS)
        for pid in members
    ):
        return "outro_grupo"
    with contextlib.suppress(ProcessLookupError, PermissionError):
        killpg(pgid, signal.SIGTERM)
    deadline = clock() + term_wait
    while group_members(pgid, proc) and clock() < deadline:
        sleep(0.1)
    if group_members(pgid, proc):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            killpg(pgid, signal.SIGKILL)
        # O kernel entrega SIGKILL já; só acompanha a saída por um instante.
        end = clock() + 2.0
        while group_members(pgid, proc) and clock() < end:
            sleep(0.05)
    return "morto"


# --- Trava por fonte -----------------------------------------------------------


def _utc_text(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_meta(path: Path) -> SourceMeta | None:
    try:
        return SourceMeta.from_json(path.read_text())
    except OSError:
        return None


def _write_atomic(path: Path, text: str) -> None:
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    try:
        tmp.write_text(text)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def _try_flock(fd: int, mode: int) -> bool:
    try:
        fcntl.flock(fd, mode | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


class HeldSourceLock:
    """A trava da fonte tomada. Soltar apaga o ``.meta`` só se ele ainda é nosso."""

    def __init__(self, fd: int, lock_path: Path, meta_path: Path, meta: SourceMeta):
        self._fd: int | None = fd
        self.lock_path = lock_path
        self.meta_path = meta_path
        self.meta = meta

    @property
    def held(self) -> bool:
        return self._fd is not None

    @property
    def run_uid(self) -> str:
        return self.meta.run_uid

    def require_held(self) -> None:
        if self._fd is None:
            raise LockNotHeld(f"a trava de {self.lock_path.name} não está tomada")

    def set_stream_pgid(self, pgid: int | None) -> None:
        """Grava no ``.meta`` o grupo do ``ingest stream`` (``None`` o apaga)."""
        self.require_held()
        if pgid is not None and (not _is_int(pgid) or pgid <= 1):
            raise ValueError(f"grupo de stream inválido: {pgid!r}")
        current = _read_meta(self.meta_path)
        if current is not None and current.run_uid != self.meta.run_uid:
            return  # o .meta não é mais nosso; não o reescrevemos
        self.meta = SourceMeta(
            pid=self.meta.pid,
            starttime=self.meta.starttime,
            pgid=self.meta.pgid,
            run_uid=self.meta.run_uid,
            started_at=self.meta.started_at,
            command=self.meta.command,
            stream_pgid=pgid,
        )
        _write_atomic(self.meta_path, self.meta.to_json())

    def release(self) -> None:
        """Apaga o ``.meta`` que gravamos e solta a trava. Repetir não faz nada."""
        if self._fd is None:
            return
        current = _read_meta(self.meta_path)
        if current is not None and current.run_uid == self.meta.run_uid:
            with contextlib.suppress(OSError):
                self.meta_path.unlink()
        fd, self._fd = self._fd, None
        os.close(fd)  # fechar o descritor solta o flock

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


class SourceLock:
    """Quem quer a trava de uma fonte. ``acquire`` devolve a trava ou ``Busy``."""

    def __init__(
        self,
        folders: Folders,
        source: str,
        *,
        command: str = "",
        run_uid: str | None = None,
        now: Callable[[], datetime] | None = None,
        proc: Path = Path("/proc"),
        locks_file: Path = Path("/proc/locks"),
        term_wait: float = ORPHAN_TERM_WAIT,
        kill_wait: float = 10.0,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.source = source
        self.lock_path = folders.travas / "fontes" / f"{source}.lock"
        self.meta_path = folders.travas / "fontes" / f"{source}.meta"
        self.command = command
        self.run_uid = run_uid or secrets.token_hex(8)
        self._now = now or (lambda: datetime.now(UTC))
        self._proc = proc
        self._locks_file = locks_file
        self._term_wait = term_wait
        self._kill_wait = kill_wait
        self._sleep = sleep
        self._clock = clock

    def acquire(self) -> HeldSourceLock | Busy:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
        try:
            old = _read_meta(self.meta_path)
            if _try_flock(fd, fcntl.LOCK_EX):
                return self._take(fd, old)
            outcome = self._recover(fd, old)
            if isinstance(outcome, Busy):
                os.close(fd)
                return outcome
            return self._take(fd, _read_meta(self.meta_path))
        except BaseException:
            with contextlib.suppress(OSError):
                os.close(fd)
            raise

    # tomada livre
    def _take(self, fd: int, old: SourceMeta | None) -> HeldSourceLock:
        if (
            old is not None
            and old.stream_pgid is not None
            and not is_same_process(old.pid, old.starttime, self._proc)
        ):
            self._kill_group(old.stream_pgid)
        pid = os.getpid()
        meta = SourceMeta(
            pid=pid,
            starttime=process_starttime(pid, self._proc) or 0,
            pgid=os.getpgrp(),
            run_uid=self.run_uid,
            started_at=_utc_text(self._now()),
            command=self.command,
            stream_pgid=None,
        )
        _write_atomic(self.meta_path, meta.to_json())
        return HeldSourceLock(fd, self.lock_path, self.meta_path, meta)

    def _kill_group(self, pgid: int) -> KillOutcome:
        return kill_orphan_group(
            pgid,
            term_wait=self._term_wait,
            proc=self._proc,
            sleep=self._sleep,
            clock=self._clock,
        )

    # trava ocupada
    def _proven_owners(self, fd: int, meta: SourceMeta | None) -> list[int]:
        """Processos provados donos da trava: têm o ``.lock`` aberto."""
        target = os.fstat(fd)
        candidates: list[int] = []
        if meta is not None and is_same_process(meta.pid, meta.starttime, self._proc):
            candidates.append(meta.pid)
        for pid, inode in read_proc_locks(self._locks_file):
            if inode == target.st_ino and pid not in candidates:
                candidates.append(pid)
        return [pid for pid in candidates if holds_file(pid, target, self._proc)]

    def _recover(self, fd: int, meta: SourceMeta | None) -> Busy | None:
        """Classifica o dono. ``None`` quando a órfã foi limpa e a trava ficou livre."""
        owners = self._proven_owners(fd, meta)
        if not owners:
            return Busy(
                "indeterminada",
                message=(
                    f"a trava de {self.source} está ocupada e não achei o processo "
                    "dono; nada foi apagado nem encerrado"
                ),
            )
        states = {pid: process_state(pid, self._proc) for pid in owners}
        running = [pid for pid in owners if states[pid] != "T" or pid == os.getpid()]
        if running:
            pid = running[0]
            since = (
                meta.started_at
                if meta is not None
                and meta.pid == pid
                and is_same_process(meta.pid, meta.starttime, self._proc)
                else None
            )
            return Busy(
                "sobreposicao",
                pid=pid,
                since=since,
                message=f"a fonte {self.source} já está em rodada (pid {pid})",
            )
        # Todos os donos provados estão parados (T): trava órfã.
        for pid in owners:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, signal.SIGKILL)
        if meta is not None and meta.pid in owners and meta.stream_pgid is not None:
            self._kill_group(meta.stream_pgid)
        current = _read_meta(self.meta_path)
        if meta is not None and current is not None and current.run_uid == meta.run_uid:
            with contextlib.suppress(OSError):
                self.meta_path.unlink()
        deadline = self._clock() + self._kill_wait
        while True:
            if _try_flock(fd, fcntl.LOCK_EX):
                return None
            if self._clock() >= deadline:
                break
            self._sleep(0.1)
        return Busy(
            "orfa",
            pid=owners[0],
            message=f"a trava órfã de {self.source} não foi liberada",
        )


# --- Trava da rodada e barreira de atualização -----------------------------------


class HeldRoundLock:
    """``rodada.lock`` tomado (compartilhado ou exclusivo); a barreira vai junto."""

    def __init__(self, fds: list[int], exclusive: bool) -> None:
        self._fds: list[int] | None = fds
        self.exclusive = exclusive

    @property
    def held(self) -> bool:
        return self._fds is not None

    def release(self) -> None:
        if self._fds is None:
            return
        fds, self._fds = self._fds, None
        for fd in fds:
            with contextlib.suppress(OSError):
                os.close(fd)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


class RoundLock:
    """``rodada.lock``: as rodadas o tomam compartilhado, a troca de geração, exclusivo.

    ``atualizando.lock`` é a barreira: quem espera pelas rodadas a toma exclusiva, e
    uma rodada que a encontra tomada desiste em vez de entrar na fila.
    """

    def __init__(
        self,
        folders: Folders,
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.round_path = folders.round_lock
        self.barrier_path = folders.updating_lock
        self._sleep = sleep
        self._clock = clock

    def _open(self, path: Path) -> int:
        path.parent.mkdir(parents=True, exist_ok=True)
        return os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)

    def acquire_shared(self, *, wait: float = ROUND_LOCK_WAIT) -> HeldRoundLock | Busy:
        """Passo do ``preparo``: confere a barreira, depois toma o ``LOCK_SH``.

        A barreira ocupada adia a rodada (``atualizacao``). O ``LOCK_SH`` só falha
        enquanto uma troca de geração a segura exclusiva, o que é curto: espera até
        ``wait`` segundos e então também adia.
        """
        barrier = self._open(self.barrier_path)
        try:
            if not _try_flock(barrier, fcntl.LOCK_SH):
                return Busy(
                    "atualizacao",
                    message="há uma atualização esperando as rodadas terminarem",
                )
        finally:
            os.close(barrier)  # só conferia; solta logo
        fd = self._open(self.round_path)
        deadline = self._clock() + wait
        while not _try_flock(fd, fcntl.LOCK_SH):
            if self._clock() >= deadline:
                os.close(fd)
                return Busy("atualizacao", message="a troca de geração não terminou")
            self._sleep(0.5)
        return HeldRoundLock([fd], exclusive=False)

    def _take_barrier(self, fd: int, patience: float) -> bool:
        """``LOCK_EX`` na barreira, insistindo por ``patience`` segundos.

        Uma rodada que está conferindo a barreira a segura compartilhada por um
        instante; isso não é outra atualização e não pode recusar esta.
        """
        deadline = self._clock() + patience
        while not _try_flock(fd, fcntl.LOCK_EX):
            now = self._clock()
            if now >= deadline:
                return False
            self._sleep(min(BARRIER_STEP, deadline - now))
        return True

    def acquire_exclusive(
        self, *, wait: float = 0.0, step: float = UPDATE_STEP
    ) -> HeldRoundLock | Busy:
        """Troca de geração: ``LOCK_EX`` em ``rodada.lock``.

        Com ``wait == 0`` é uma tentativa só: rodada em curso devolve
        ``Busy("rodada")``. Com ``wait > 0`` toma antes a barreira, para que novas
        rodadas não entrem, e espera em passos de ``step`` segundos; vencido o prazo,
        solta a barreira e devolve ``Busy("rodada")``.
        """
        barrier: int | None = None
        if wait > 0:
            barrier = self._open(self.barrier_path)
            if not self._take_barrier(barrier, min(wait, BARRIER_WAIT)):
                os.close(barrier)
                return Busy("atualizacao", message="outra atualização já espera")
        fd = self._open(self.round_path)
        deadline = self._clock() + wait
        while not _try_flock(fd, fcntl.LOCK_EX):
            now = self._clock()
            if now >= deadline:
                os.close(fd)
                if barrier is not None:
                    os.close(barrier)
                return Busy("rodada", message="há rodada em curso")
            self._sleep(min(step, deadline - now))
        return HeldRoundLock([fd] + ([barrier] if barrier is not None else []), True)
