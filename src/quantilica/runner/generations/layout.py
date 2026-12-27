"""Layout das gerações: ids, montagem, troca atômica, volta, retenção e varredura.

Tudo vive sob ``<pasta>/geracoes/``::

    atual -> <id>               link relativo, só o id
    historico                   "<UTC> <promover|voltar> <novo> <anterior ou ->"
    .atualizar.lock             exclusivo de quem atualiza
    <id>/MONTANDO               pid e starttime de quem monta; removido por último
    <id>/venv, pylock.toml, geracao.json
    <id>/CONFERIDA              criado só depois das conferências e do chmod

Regra de ouro: este módulo nunca apaga uma pasta sem ``geracao.json``, com uma única
exceção, a montagem morta (id válido, ``MONTANDO``, sem ``CONFERIDA`` e dono que não
existe mais). Ele não executa ``uv`` nem apaga interpretadores gerenciados.
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import shutil
import stat
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Self

from quantilica.runner.generations.current import (
    CURRENT_NAME,
    GENERATION_FILE,
    GenerationError,
    is_generation_id,
)
from quantilica.runner.locks import is_same_process, process_starttime

MOUNTING_NAME = "MONTANDO"
CHECKED_NAME = "CONFERIDA"
HISTORY_NAME = "historico"
LOCK_NAME = ".atualizar.lock"
KEEP_NEWEST = 3
EXIT_NO_TARGET = 3
ID_STAMP = "%Y%m%dT%H%M%S"

Action = Literal["promover", "voltar"]


class NoRollbackTarget(GenerationError):
    """Não há geração usável para onde voltar."""

    exit_code = EXIT_NO_TARGET


class UpdateLockBusy(GenerationError):
    """Outro processo segura ``.atualizar.lock``."""

    exit_code = 75


# --- ids ----------------------------------------------------------------------


def lock_digest(pylock: bytes) -> str:
    """SHA-256 em hexadecimal do conteúdo do ``pylock.toml``."""
    return hashlib.sha256(pylock).hexdigest()


def make_generation_id(lock_sha256: str, now: datetime) -> str:
    """``AAAAMMDDTHHMMSS-<8 hex do sha256 do lock>`` com a hora em UTC."""
    if now.tzinfo is None:
        raise ValueError("a hora da geração deve ter fuso")
    gen_id = f"{now.astimezone(UTC).strftime(ID_STAMP)}-{lock_sha256[:8]}"
    if not is_generation_id(gen_id):
        raise ValueError(f"sha256 inválido para o id da geração: {lock_sha256!r}")
    return gen_id


def generation_usable(folder: Path) -> bool:
    """Id válido, ``geracao.json``, ``CONFERIDA`` e os dois executáveis do venv."""
    if not is_generation_id(folder.name) or not folder.is_dir():
        return False
    if (
        not (folder / GENERATION_FILE).is_file()
        or not (folder / CHECKED_NAME).is_file()
    ):
        return False
    bin_dir = folder / "venv" / "bin"
    return all(
        (bin_dir / name).is_file() and os.access(bin_dir / name, os.X_OK)
        for name in ("python", "quantilica")
    )


geracao_usavel = generation_usable


def list_generations(base: Path) -> list[str]:
    """Ids de pastas com nome válido, do mais velho ao mais novo (ordem por nome)."""
    try:
        entries = list(base.iterdir())
    except FileNotFoundError:
        return []
    return sorted(
        e.name
        for e in entries
        if is_generation_id(e.name) and e.is_dir() and not e.is_symlink()
    )


def usable_generations(base: Path) -> list[str]:
    return [g for g in list_generations(base) if generation_usable(base / g)]


def current_id(base: Path) -> str | None:
    """Id para o qual ``atual`` aponta (só o link, sem conferir a pasta)."""
    try:
        target = os.readlink(base / CURRENT_NAME)
    except OSError:
        return None
    name = Path(target).name
    return name if is_generation_id(name) else None


# --- trava de quem atualiza ----------------------------------------------------


class UpdateLock:
    """``flock`` exclusivo em ``.atualizar.lock``; solto também se o processo morrer."""

    def __init__(self, base: Path) -> None:
        self.path = base / LOCK_NAME
        self._fd: int | None = None

    def acquire(self) -> Self:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            raise UpdateLockBusy(
                "outra atualização está em curso; tente de novo depois"
            ) from exc
        self._fd = fd
        return self

    def release(self) -> None:
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def __enter__(self) -> Self:
        return self.acquire()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.release()


# --- montagem ------------------------------------------------------------------


def _write_atomic(path: Path, text: str) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def _rmtree(path: Path) -> None:
    """Remove a árvore, devolvendo a escrita ao que a impede (geração já protegida)."""

    def retry(func: Callable[..., Any], target: str, exc: BaseException) -> None:
        if not isinstance(exc, PermissionError):
            raise exc
        parent = os.path.dirname(target)
        for item in (parent, target):
            with contextlib.suppress(OSError):
                if not os.path.islink(item):
                    os.chmod(item, os.stat(item).st_mode | stat.S_IRWXU)
        func(target)

    shutil.rmtree(path, onexc=retry)


@dataclass
class NewGeneration:
    """Pasta de geração em montagem. ``created`` é a marca "criei esta pasta"."""

    base: Path
    id: str
    created: bool = field(default=True)

    @property
    def path(self) -> Path:
        return self.base / self.id

    def disarm(self) -> None:
        """Desliga a marca: a pasta passa a ser a geração em uso e não se apaga."""
        self.created = False

    def discard(self) -> None:
        """Apaga a pasta, mas só se esta montagem a criou."""
        if self.created:
            self.created = False
            if self.path.exists():
                _rmtree(self.path)

    def seal(
        self,
        info: Mapping[str, Any],
        *,
        chmod: Callable[[Path], None] | None = None,
    ) -> None:
        """Grava o ``geracao.json``, aplica ``chmod`` e sela com ``CONFERIDA``."""
        seal_generation(self.path, info, chmod=chmod)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            self.discard()


def begin_generation(
    base: Path, gen_id: str, *, pid: int | None = None
) -> NewGeneration:
    """Cria ``<base>/<id>`` com ``MONTANDO`` (pid e starttime de quem monta).

    Falha se a pasta já existir: um id nunca é reaproveitado. Se a gravação do
    ``MONTANDO`` falhar, a pasta recém-criada é removida.
    """
    if not is_generation_id(gen_id):
        raise ValueError(f"id de geração inválido: {gen_id!r}")
    owner = os.getpid() if pid is None else pid
    starttime = process_starttime(owner)
    if starttime is None:
        raise OSError(f"não consegui ler o starttime do processo {owner}")
    base.mkdir(parents=True, exist_ok=True)
    folder = base / gen_id
    folder.mkdir()
    new = NewGeneration(base, gen_id)
    try:
        _write_atomic(
            folder / MOUNTING_NAME,
            json.dumps({"pid": owner, "starttime": starttime}),
        )
    except BaseException:
        new.discard()
        raise
    return new


def seal_generation(
    folder: Path,
    info: Mapping[str, Any],
    *,
    chmod: Callable[[Path], None] | None = None,
) -> None:
    """Ordem: ``geracao.json``, ``chmod``, ``CONFERIDA``, remoção de ``MONTANDO``."""
    _write_atomic(
        folder / GENERATION_FILE,
        json.dumps(dict(info), ensure_ascii=False, indent=2, sort_keys=True) + "\n",
    )
    if chmod is not None:
        chmod(folder)
    _write_atomic(folder / CHECKED_NAME, "")
    (folder / MOUNTING_NAME).unlink(missing_ok=True)


# --- histórico e pilha ---------------------------------------------------------


def _history_lines(base: Path) -> list[tuple[str, Action, str, str | None]]:
    try:
        text = (base / HISTORY_NAME).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return []
    rows: list[tuple[str, Action, str, str | None]] = []
    for line in text.splitlines():
        parts = line.split()
        if len(parts) != 4 or parts[1] not in ("promover", "voltar"):
            continue
        stamp, action, new, previous = parts
        if not is_generation_id(new):
            continue
        prev = previous if is_generation_id(previous) else None
        rows.append((stamp, action, new, prev))  # type: ignore[arg-type]
    return rows


def append_history(
    base: Path, action: Action, new: str, previous: str | None, now: datetime
) -> None:
    """Acrescenta uma linha com uma única escrita em modo ``O_APPEND``."""
    stamp = now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"{stamp} {action} {new} {previous or '-'}\n"
    fd = os.open(
        base / HISTORY_NAME,
        os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_CLOEXEC,
        0o644,
    )
    try:
        os.write(fd, line.encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)


def history_ids(base: Path) -> set[str]:
    """Todos os ids que o histórico cita."""
    found: set[str] = set()
    for _, _, new, previous in _history_lines(base):
        found.add(new)
        if previous:
            found.add(previous)
    return found


def history_stack(base: Path) -> list[str]:
    """Pilha reconstruída: ``promover`` empilha, ``voltar`` desempilha."""
    stack: list[str] = []
    for _, action, new, previous in _history_lines(base):
        if action == "promover":
            if not stack and previous:
                stack.append(previous)
            if not stack or stack[-1] != new:
                stack.append(new)
        else:
            if previous and previous in stack:
                del stack[len(stack) - 1 - stack[::-1].index(previous) :]
            if not stack or stack[-1] != new:
                stack.append(new)
    return stack


def rollback_target(base: Path) -> str | None:
    """Destino do ``--voltar``: o item abaixo da atual que seja usável.

    Se a pilha não termina na atual (histórico perdido ou troca interrompida), vale a
    geração usável mais nova entre as mais velhas que a atual, por nome.
    """
    current = current_id(base)
    if current is None:
        return None
    stack = history_stack(base)
    if stack and stack[-1] == current:
        for candidate in reversed(stack[:-1]):
            if candidate != current and generation_usable(base / candidate):
                return candidate
        return None
    older = [g for g in usable_generations(base) if g < current]
    return older[-1] if older else None


# --- troca ---------------------------------------------------------------------


def switch_current(
    base: Path, gen_id: str, *, before_rename: Callable[[], None] | None = None
) -> None:
    """Aponta ``atual`` para ``gen_id`` com um único ``rename``.

    ``before_rename`` roda imediatamente antes: é onde quem montou desliga a marca
    "criei esta pasta", para um sinal no meio nunca apagar a geração que acabou de
    virar a em uso.
    """
    if not is_generation_id(gen_id):
        raise ValueError(f"id de geração inválido: {gen_id!r}")
    tmp = base / f".atual.{os.getpid()}"
    with contextlib.suppress(FileNotFoundError):
        tmp.unlink()
    os.symlink(gen_id, tmp)
    try:
        if before_rename is not None:
            before_rename()
        os.replace(tmp, base / CURRENT_NAME)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def promote(
    base: Path,
    gen_id: str,
    now: datetime,
    *,
    before_rename: Callable[[], None] | None = None,
) -> None:
    """Troca ``atual`` e registra ``promover`` no histórico."""
    previous = current_id(base)
    switch_current(base, gen_id, before_rename=before_rename)
    append_history(base, "promover", gen_id, previous, now)


def rollback(base: Path, now: datetime) -> str:
    """Volta para o destino da pilha; não remove a geração de onde saiu."""
    previous = current_id(base)
    target = rollback_target(base)
    if target is None:
        raise NoRollbackTarget("não há geração anterior usável para onde voltar")
    switch_current(base, target)
    append_history(base, "voltar", target, previous, now)
    return target


# --- processos vivos, retenção e varredura ------------------------------------------


def generations_in_use(
    base: Path, ids: Iterable[str], proc: Path = Path("/proc")
) -> set[str]:
    """Ids de ``ids`` cuja pasta aparece na linha de comando de algum processo vivo."""
    wanted = list(ids)
    if not wanted:
        return set()
    roots = {str(base), os.path.realpath(base)}
    lines: list[str] = []
    try:
        entries = list(proc.iterdir())
    except OSError:
        return set()
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        lines.append(raw.decode("utf-8", errors="replace"))
    return {
        gen_id
        for gen_id in wanted
        if any(f"{root}/{gen_id}" in text for root in roots for text in lines)
    }


@dataclass(frozen=True)
class RetentionResult:
    removed: tuple[str, ...]
    #: Pastas que a regra mandava remover e que um processo vivo ainda usa.
    busy: tuple[str, ...]
    kept: tuple[str, ...]


def apply_retention(
    base: Path,
    *,
    keep: int = KEEP_NEWEST,
    protect: Collection[str] = (),
    proc: Path = Path("/proc"),
) -> RetentionResult:
    """Guarda as ``keep`` mais novas, a em uso e o destino da volta; remove o resto.

    Só conta pastas usáveis. Uma geração com processo vivo na linha de comando é
    poupada e entra em ``busy``. Depois de uma volta funda podem sobrar mais que
    ``keep + 2`` pastas: é o esperado.
    """
    usable = usable_generations(base)
    protected = set(protect) | set(usable[-keep:] if keep > 0 else [])
    for extra in (current_id(base), rollback_target(base)):
        if extra:
            protected.add(extra)
    candidates = [g for g in usable if g not in protected]
    live = generations_in_use(base, candidates, proc)
    removed: list[str] = []
    for gen_id in candidates:
        if gen_id in live:
            continue
        _discard(base, gen_id)
        removed.append(gen_id)
    kept = tuple(g for g in usable if g not in removed)
    return RetentionResult(tuple(removed), tuple(sorted(live)), kept)


DISCARD_PREFIX = ".removendo-"


def _discard(base: Path, gen_id: str) -> None:
    """Tira a pasta do conjunto de gerações com um rename e só então a apaga.

    Se o processo cair no meio do apagamento, o que sobra já não tem nome de geração
    e a próxima varredura (:func:`sweep_discarded`) termina o serviço.
    """
    target = base / f"{DISCARD_PREFIX}{gen_id}"
    os.rename(base / gen_id, target)
    _rmtree(target)


def sweep_discarded(base: Path) -> list[str]:
    """Apaga as pastas de descarte que um apagamento interrompido deixou."""
    try:
        names = sorted(
            e.name
            for e in os.scandir(base)
            if e.name.startswith(DISCARD_PREFIX) and e.is_dir(follow_symlinks=False)
        )
    except OSError:
        return []
    for name in names:
        _rmtree(base / name)
    return names


def _mounting_owner(folder: Path) -> tuple[int, int] | None:
    try:
        data = json.loads((folder / MOUNTING_NAME).read_text(encoding="utf-8"))
        pid, starttime = data["pid"], data["starttime"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if isinstance(pid, int) and isinstance(starttime, int):
        return pid, starttime
    return None


def sweep_dead_mountings(base: Path, *, proc: Path = Path("/proc")) -> list[str]:
    """Apaga montagens mortas; chame com ``.atualizar.lock`` na mão.

    Só apaga pasta de id válido com ``MONTANDO`` legível, sem ``CONFERIDA``, cujo dono
    não existe mais ou tem outro ``starttime``. Nunca toca a ``atual``, uma pasta que o
    histórico cita ou uma com ``CONFERIDA``. Pasta sem ``MONTANDO`` legível fica.
    """
    sweep_discarded(base)
    cited = history_ids(base)
    current = current_id(base)
    removed: list[str] = []
    for gen_id in list_generations(base):
        folder = base / gen_id
        if gen_id == current or gen_id in cited:
            continue
        if (folder / CHECKED_NAME).exists() or not (folder / MOUNTING_NAME).exists():
            continue
        owner = _mounting_owner(folder)
        if owner is None or is_same_process(owner[0], owner[1], proc):
            continue
        _rmtree(folder)
        removed.append(gen_id)
    return removed


@contextlib.contextmanager
def updating(base: Path) -> Iterator[UpdateLock]:
    """``with updating(base):`` toma a trava exclusiva de quem atualiza."""
    with UpdateLock(base) as lock:
        yield lock
