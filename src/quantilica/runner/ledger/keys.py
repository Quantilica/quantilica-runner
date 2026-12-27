"""Chaves de host: formato, hash, cadastro local e chave do host único.

Formato ``qrk1.<id>.<segredo>``: ``<id>`` tem 8 caracteres hexadecimais e o
``<segredo>`` vem de ``secrets.token_urlsafe(32)``. O banco guarda só o
``sha256`` do segredo; o texto da chave aparece uma vez, no retorno de
``HostKeys.create``, e no arquivo ``0600`` da chave local.
"""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import sqlite3
import stat
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from . import db
from .clock import Clock, SystemClock, to_db

KEY_PREFIX = "qrk1"
_ID_RE = re.compile(r"[0-9a-f]{8}")
_SECRET_RE = re.compile(r"[A-Za-z0-9_-]+")
_MAX_ID_ATTEMPTS = 50


class HostKeyError(RuntimeError):
    """Recusa de uma operação local sobre chaves (mensagem para quem opera)."""


class HostKeyConflict(HostKeyError):
    """Nome repetido ou fonte de conversão que já pertence a outra chave ativa."""

    def __init__(self, message: str, *, other_key: str | None = None) -> None:
        super().__init__(message)
        self.other_key = other_key


@dataclass(frozen=True)
class KeyInfo:
    """Dados públicos de uma chave (nunca o hash nem o texto)."""

    id: str
    name: str
    policy: bool
    created_at: str
    revoked_at: str | None
    collect: tuple[str, ...]
    convert: tuple[str, ...]


def hash_secret(secret: str) -> str:
    """``sha256`` do segredo em hexadecimal (o que o banco guarda)."""
    return hashlib.sha256(secret.encode()).hexdigest()


def format_key(key_id: str, secret: str) -> str:
    """Monta o texto ``qrk1.<id>.<segredo>``."""
    return f"{KEY_PREFIX}.{key_id}.{secret}"


def parse_key(text: str) -> tuple[str, str] | None:
    """Divide o texto em ``(id, segredo)``; ``None`` se a forma não é a da chave."""
    parts = text.split(".")
    if len(parts) != 3 or parts[0] != KEY_PREFIX:
        return None
    key_id, secret = parts[1], parts[2]
    if not _ID_RE.fullmatch(key_id) or not _SECRET_RE.fullmatch(secret):
        return None
    return key_id, secret


def _new_secret() -> str:
    return secrets.token_urlsafe(32)


def _sources(
    conn: sqlite3.Connection, key_id: str, role: str, *, active_only: bool = False
) -> tuple[str, ...]:
    sql = "SELECT source_id FROM host_key_source WHERE key_id = ? AND role = ?"
    if active_only:
        sql += " AND active = 1"
    rows = conn.execute(sql + " ORDER BY source_id", (key_id, role)).fetchall()
    return tuple(row[0] for row in rows)


def _clean(sources: Iterable[str]) -> tuple[str, ...]:
    cleaned = sorted(set(sources))
    if any(not isinstance(s, str) or not s for s in cleaned):
        raise HostKeyError("Identificador de fonte vazio ou inválido.")
    return tuple(cleaned)


def _write_sources(
    conn: sqlite3.Connection,
    key_id: str,
    collect: tuple[str, ...],
    convert: tuple[str, ...],
) -> None:
    """Substitui as duas listas da chave; recusa conversão que é de outra chave.

    A lista de coleta limita o que a chave pode enviar: o servidor recusa (403) o
    item que repete o par (caminho, sha256) ou o ``event_id`` de uma versão de fonte
    fora dessa lista. Fontes que gravam no mesmo caminho com o mesmo conteúdo
    precisam, portanto, estar na lista de coleta da mesma chave (na prática, ser
    coletadas pelo mesmo host).
    """
    for source_id in convert:
        owner = conn.execute(
            "SELECT k.name FROM host_key_source s JOIN host_key k ON k.id = s.key_id"
            " WHERE s.source_id = ? AND s.role = 'convert' AND s.active = 1"
            " AND s.key_id <> ?",
            (source_id, key_id),
        ).fetchone()
        if owner is not None:
            raise HostKeyConflict(
                f"A fonte '{source_id}' já está na lista de conversão da chave "
                f"'{owner[0]}'.",
                other_key=owner[0],
            )
    conn.execute("DELETE FROM host_key_source WHERE key_id = ?", (key_id,))
    for role, sources in (("collect", collect), ("convert", convert)):
        conn.executemany(
            "INSERT INTO host_key_source (key_id, source_id, role, active)"
            " VALUES (?, ?, ?, 1)",
            [(key_id, source_id, role) for source_id in sources],
        )


class HostKeys:
    """Cadastro de chaves sobre o arquivo do ledger (uma conexão por chamada)."""

    def __init__(self, path: str, *, clock: Clock | None = None) -> None:
        self.path = path
        self.clock: Clock = clock or SystemClock()

    def create(
        self,
        name: str,
        collect: Iterable[str] = (),
        convert: Iterable[str] = (),
        policy: bool = False,
    ) -> str:
        """Cria a chave e devolve o texto, que não se recupera depois."""
        if not name:
            raise HostKeyError("O nome da chave não pode ser vazio.")
        collect_t, convert_t = _clean(collect), _clean(convert)
        secret = _new_secret()
        conn = db.connect(self.path)
        try:
            with db.write(conn):
                key_id = self._free_id(conn)
                self._insert(conn, key_id, name, hash_secret(secret), policy)
                _write_sources(conn, key_id, collect_t, convert_t)
        finally:
            conn.close()
        return format_key(key_id, secret)

    @staticmethod
    def _free_id(conn: sqlite3.Connection) -> str:
        for _ in range(_MAX_ID_ATTEMPTS):
            key_id = secrets.token_hex(4)
            if (
                conn.execute(
                    "SELECT 1 FROM host_key WHERE id = ?", (key_id,)
                ).fetchone()
                is None
            ):
                return key_id
        raise HostKeyError("Não foi possível sortear um identificador livre.")

    def _insert(
        self,
        conn: sqlite3.Connection,
        key_id: str,
        name: str,
        secret_hash: str,
        policy: bool,
    ) -> None:
        taken = conn.execute(
            "SELECT 1 FROM host_key WHERE name = ?", (name,)
        ).fetchone()
        if taken is not None:
            raise HostKeyConflict(f"Já existe uma chave chamada '{name}'.")
        conn.execute(
            "INSERT INTO host_key (id, name, secret_hash, policy, created_at)"
            " VALUES (?, ?, ?, ?, ?)",
            (key_id, name, secret_hash, int(policy), to_db(self.clock.now())),
        )

    def set_sources(
        self, key_id: str, collect: Iterable[str], convert: Iterable[str]
    ) -> None:
        """Troca as duas listas de uma chave ativa."""
        collect_t, convert_t = _clean(collect), _clean(convert)
        conn = db.connect(self.path)
        try:
            with db.write(conn):
                self._require_active(conn, key_id)
                _write_sources(conn, key_id, collect_t, convert_t)
        finally:
            conn.close()

    @staticmethod
    def _require_active(conn: sqlite3.Connection, key_id: str) -> None:
        row = conn.execute(
            "SELECT revoked_at FROM host_key WHERE id = ?", (key_id,)
        ).fetchone()
        if row is None:
            raise HostKeyError(f"Chave '{key_id}' não existe.")
        if row[0] is not None:
            raise HostKeyError(f"Chave '{key_id}' está revogada.")

    def revoke(self, key_id: str) -> None:
        """Revoga a chave e libera as fontes dela, na mesma transação."""
        conn = db.connect(self.path)
        try:
            with db.write(conn):
                row = conn.execute(
                    "SELECT revoked_at FROM host_key WHERE id = ?", (key_id,)
                ).fetchone()
                if row is None:
                    raise HostKeyError(f"Chave '{key_id}' não existe.")
                if row[0] is not None:
                    return
                conn.execute(
                    "UPDATE host_key_source SET active = 0 WHERE key_id = ?", (key_id,)
                )
                conn.execute(
                    "UPDATE host_key SET revoked_at = ? WHERE id = ?",
                    (to_db(self.clock.now()), key_id),
                )
        finally:
            conn.close()

    def list(self) -> list[KeyInfo]:
        """Todas as chaves, por nome, sem o hash."""
        conn = db.connect(self.path)
        try:
            with db.read(conn):
                rows = conn.execute(
                    "SELECT id, name, policy, created_at, revoked_at FROM host_key"
                    " ORDER BY name"
                ).fetchall()
                return [
                    KeyInfo(
                        id=row[0],
                        name=row[1],
                        policy=bool(row[2]),
                        created_at=row[3],
                        revoked_at=row[4],
                        collect=_sources(conn, row[0], "collect", active_only=True),
                        convert=_sources(conn, row[0], "convert", active_only=True),
                    )
                    for row in rows
                ]
        finally:
            conn.close()

    def _register_local(
        self,
        text: str,
        name: str,
        collect: tuple[str, ...],
        convert: tuple[str, ...],
        policy: bool,
    ) -> None:
        """Garante a linha da chave local para o texto dado (idempotente)."""
        parsed = parse_key(text)
        if parsed is None:
            raise HostKeyError("O arquivo da chave não tem o formato de uma chave.")
        key_id, secret = parsed
        secret_hash = hash_secret(secret)
        conn = db.connect(self.path)
        try:
            with db.write(conn):
                row = conn.execute(
                    "SELECT id, secret_hash, revoked_at, policy FROM host_key"
                    " WHERE name = ?",
                    (name,),
                ).fetchone()
                if row is None:
                    clash = conn.execute(
                        "SELECT 1 FROM host_key WHERE id = ?", (key_id,)
                    ).fetchone()
                    if clash is not None:
                        raise HostKeyError(
                            f"O identificador '{key_id}' do arquivo já pertence a "
                            "outra chave; faça a rotação explícita."
                        )
                    self._insert(conn, key_id, name, secret_hash, policy)
                    _write_sources(conn, key_id, collect, convert)
                    return
                if row[2] is not None:
                    raise HostKeyError(
                        f"A chave '{name}' foi revogada; faça a rotação explícita."
                        " Ela não é regerada sozinha."
                    )
                if not secrets.compare_digest(row[1], secret_hash):
                    raise HostKeyError(
                        f"Já existe uma chave ativa '{name}' com outro segredo que o "
                        "do arquivo; faça a rotação explícita."
                    )
                if bool(row[3]) != policy:
                    conn.execute(
                        "UPDATE host_key SET policy = ? WHERE id = ?",
                        (int(policy), row[0]),
                    )
                if (
                    _sources(conn, row[0], "collect", active_only=True) != collect
                    or _sources(conn, row[0], "convert", active_only=True) != convert
                ):
                    _write_sources(conn, row[0], collect, convert)
        finally:
            conn.close()


def read_key_file(path: Path) -> str | None:
    """Lê o arquivo da chave local; ``None`` se não existe.

    Recusa link simbólico, dono diferente do usuário atual e arquivo legível por
    outros.
    """
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return None
    if stat.S_ISLNK(info.st_mode):
        raise HostKeyError(f"O arquivo da chave ({path.name}) é um link simbólico.")
    if not stat.S_ISREG(info.st_mode):
        raise HostKeyError(f"O arquivo da chave ({path.name}) não é um arquivo comum.")
    if info.st_uid != os.getuid():
        raise HostKeyError(f"O arquivo da chave ({path.name}) é de outro usuário.")
    if info.st_mode & 0o077:
        raise HostKeyError(
            f"O arquivo da chave ({path.name}) tem permissões abertas demais; use 0600."
        )
    return path.read_text(encoding="utf-8").strip()


def _publish_key_file(path: Path, text: str) -> None:
    """Publica o arquivo por ``os.link`` (falha se o destino já existe)."""
    parent = path.parent
    if not parent.exists():
        try:
            parent.mkdir(parents=True, mode=0o700)
            os.chmod(parent, 0o700)
        except FileExistsError:
            pass  # outro processo criou a pasta primeiro
    tmp = parent / f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.link(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def ensure_local_key(
    keys: HostKeys,
    key_file: str | Path,
    name: str,
    collect: Iterable[str] = (),
    convert: Iterable[str] = (),
    *,
    policy: bool = True,
) -> str:
    """Garante a chave do host único: arquivo ``0600`` e linha no banco.

    Ordem: arquivo primeiro, banco depois; se o processo cair no meio, a próxima
    chamada registra o hash do arquivo em vez de gerar outra chave. Dois processos
    juntos convergem para o arquivo de quem publicou primeiro. Uma chave revogada
    ou com outro segredo no banco nunca é regerada sozinha.
    """
    path = Path(key_file)
    collect_t, convert_t = _clean(collect), _clean(convert)
    text = read_key_file(path)
    if text is None:
        candidate = format_key(secrets.token_hex(4), _new_secret())
        try:
            _publish_key_file(path, candidate)
        except FileExistsError:
            pass  # perdeu a corrida: vale o arquivo do vencedor
        text = read_key_file(path)
        if text is None:
            raise HostKeyError("O arquivo da chave não pôde ser lido após a criação.")
    keys._register_local(text, name, collect_t, convert_t, policy)
    return text
