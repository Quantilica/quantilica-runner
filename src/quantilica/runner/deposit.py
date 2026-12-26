"""Depósito por conteúdo do bruto.

Cada versão registrada no ledger vira um objeto imutável em
``bruto/_versoes/<fonte>/<sha256><sufixo>``. O objeto é, sempre que possível, o mesmo
inode do arquivo que o fetcher gravou (hardlink); sem hardlink entre as pastas há o
reflink e, só quando a configuração pede, a cópia. Nunca há recuo silencioso: quem não
pode ligar recebe um erro com o caminho das duas pastas.

Ao lado de cada objeto ficam um ``.registro.json`` (tamanho, data e caminhos) e, por
caminho de origem, um sidecar ``.<h8>.manifest.json``. O módulo não importa o ledger:
o chamador entrega o que o ledger diz (tamanho, SHA-256).
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import secrets
import shutil
import stat
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from quantilica.core.ledger_contract import versioned_path

from quantilica.runner.paths import FICLONE, describe_mount

EXIT_CONFIG = 78

REGISTRO_SUFFIX = ".registro.json"
MANIFEST_SUFFIX = ".manifest.json"
REGISTRO_VERSION = 1
_CHUNK = 1024 * 1024
_WRITE_BITS = 0o222
#: Erros de ``link`` que dizem "estas duas pastas não se ligam".
_LINK_UNAVAILABLE = {errno.EXDEV, errno.EPERM, errno.EMLINK, errno.ENOTSUP}
#: Erros de ``FICLONE`` que dizem "o sistema de arquivos não clona".
_REFLINK_UNAVAILABLE = {
    errno.EOPNOTSUPP,
    errno.ENOTSUP,
    errno.EXDEV,
    errno.EINVAL,
    errno.ENOTTY,
    errno.ENOSYS,
    errno.EPERM,
}
_OBJECT_NAME = re.compile(r"^[0-9a-f]{64}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_MANIFEST_NAME = re.compile(r"\.[0-9a-f]{8}\.manifest\.json$")

Recurso = Literal["reflink", "copia", "recusar"]
StoreMode = Literal["existente", "hardlink", "reflink", "copia"]


class DepositError(Exception):
    """Base dos erros do depósito."""


class DepositLinkError(DepositError):
    """O bruto e o depósito não se ligam e a configuração não permite recuar."""

    exit_code = EXIT_CONFIG


class DepositConflict(DepositError):
    """Já existe, no nome do objeto, um conteúdo que não é o SHA-256 declarado."""


@dataclass(frozen=True)
class StoredObject:
    """O que o ``store`` devolve."""

    path: Path
    mode: StoreMode
    sha256: str
    size: int
    registro: Path
    sidecar: Path | None


@dataclass(frozen=True)
class Verification:
    """Resultado da conferência de um objeto."""

    status: Literal["ok", "adulterado", "ausente"]
    path: Path
    expected: str = ""
    found: str = ""
    rehashed: bool = False
    mode_fixed: bool = False

    @property
    def ok(self) -> bool:
        return self.status == "ok"


@dataclass(frozen=True)
class AuditResult:
    """Soma da auditoria de uma fonte."""

    source: str
    objects: int = 0
    ok: int = 0
    orphans: int = 0
    orphan_bytes: int = 0
    bytes: int = 0
    mode_fixed: int = 0
    tampered: tuple[Verification, ...] = field(default_factory=tuple)

    @property
    def clean(self) -> bool:
        return not self.tampered


def registro_of(objeto: Path) -> Path:
    """Registro local do objeto."""
    return objeto.with_name(objeto.name + REGISTRO_SUFFIX)


def sidecar_of(objeto: Path, original_path: str) -> Path:
    """Sidecar do caminho: um por caminho, ``h8`` = 8 hex do SHA-256 do caminho."""
    h8 = hashlib.sha256(original_path.encode("utf-8")).hexdigest()[:8]
    return objeto.with_name(f"{objeto.name}.{h8}{MANIFEST_SUFFIX}")


def raw_sidecar_of(raw: Path) -> Path:
    """Sidecar que o core grava ao lado do arquivo do bruto."""
    return raw.with_name(raw.name + MANIFEST_SUFFIX)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while chunk := handle.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _temp_beside(target: Path) -> Path:
    return target.with_name(f".tmp-{os.getpid()}-{secrets.token_hex(4)}-{target.name}")


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_registro(path: Path) -> dict[str, object] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    if data.get("versao") != REGISTRO_VERSION:
        return None
    if not isinstance(data.get("sha256"), str):
        return None
    if not isinstance(data.get("size"), int) or not isinstance(
        data.get("mtime_ns"), int
    ):
        return None
    return data


def _check_identity(original_path: str, sha256: str) -> None:
    """Recusa o que sairia de ``_versoes``: o depósito é uma interface pública."""
    if not _SHA256.fullmatch(sha256):
        raise DepositError(f"sha256 inválido: {sha256!r}")
    parts = original_path.split("/")
    if (
        not original_path
        or original_path.startswith("/")
        or any(part in ("", ".", "..") for part in parts)
        or "\x00" in original_path
    ):
        raise DepositError(f"caminho de origem inválido: {original_path!r}")


def _moved(info: os.stat_result, record: Mapping[str, object]) -> bool:
    """O objeto é outro inode que o registrado (registro antigo não diz: não conta)."""
    ino, dev = record.get("ino"), record.get("dev")
    if not isinstance(ino, int) or not isinstance(dev, int):
        return False
    return (info.st_ino, info.st_dev) != (ino, dev)


def _write_registro(path: Path, data: Mapping[str, object]) -> None:
    tmp = _temp_beside(path)
    try:
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _drop_write(path: Path) -> None:
    mode = stat.S_IMODE(os.stat(path).st_mode)
    if mode & _WRITE_BITS:
        os.chmod(path, mode & ~_WRITE_BITS)


def _paths_of(record: Mapping[str, object] | None) -> list[str]:
    raw = record.get("caminhos") if record else None
    if not isinstance(raw, list):
        return []
    return [item for item in raw if isinstance(item, str)]


class Deposit:
    """Depósito por conteúdo de um ``bruto``."""

    def __init__(self, bruto: Path, recurso: Recurso = "reflink") -> None:
        self.bruto = bruto
        self.recurso: Recurso = recurso

    # --- caminhos --------------------------------------------------------------

    def object_path(self, original_path: str, sha256: str) -> Path:
        _check_identity(original_path, sha256)
        return self.bruto / versioned_path(original_path, sha256)

    def source_dir(self, source: str) -> Path:
        return self.bruto / "_versoes" / source

    # --- store -----------------------------------------------------------------

    def store(
        self,
        raw: Path,
        original_path: str,
        sha256: str,
        *,
        mode_hint: int | None = None,
    ) -> StoredObject:
        """Guarda o arquivo ``raw`` como objeto do conteúdo ``sha256``.

        ``mode_hint`` existe só para casar com a assinatura usada pelos chamadores;
        o depósito não depende dele.
        """
        del mode_hint
        objeto = self.object_path(original_path, sha256)
        objeto.parent.mkdir(parents=True, exist_ok=True)
        registro = registro_of(objeto)
        mode: StoreMode
        fresh = False
        if os.path.lexists(objeto):
            mode = self._adopt_existing(objeto, registro, raw, sha256)
        else:
            try:
                mode = self._place(raw, objeto)
                fresh = True
            except FileExistsError:
                mode = self._adopt_existing(objeto, registro, raw, sha256)
        if fresh:
            self._confirm_fresh(objeto, sha256)
        _drop_write(objeto)
        sidecar = self._link_sidecar(
            raw,
            objeto,
            original_path,
            relink=fresh or self._is_same_version(raw, objeto),
            sha256=sha256,
        )
        info = os.stat(objeto)
        record = _read_registro(registro)
        paths = _paths_of(record)
        if original_path not in paths:
            paths.append(original_path)
        _write_registro(
            registro,
            {
                "versao": REGISTRO_VERSION,
                "sha256": sha256,
                "size": info.st_size,
                "mtime_ns": info.st_mtime_ns,
                "dev": info.st_dev,
                "ino": info.st_ino,
                "registrado_em": (record or {}).get("registrado_em") or _now(),
                "modo": (record or {}).get("modo") or mode,
                "caminhos": sorted(paths),
            },
        )
        return StoredObject(objeto, mode, sha256, info.st_size, registro, sidecar)

    @staticmethod
    def _confirm_fresh(objeto: Path, sha256: str) -> None:
        """Objeto recém-criado: o ``raw`` pode ter sido trocado depois do hash."""
        found = sha256_file(objeto)
        if found != sha256:
            objeto.unlink(missing_ok=True)
            raise DepositConflict(
                f"o arquivo guardado tem o conteúdo {found}, não o {sha256} "
                "declarado: o bruto mudou entre o hash e o depósito"
            )

    @staticmethod
    def _is_same_version(raw: Path, objeto: Path) -> bool:
        """O ``raw`` ainda é a versão do objeto (mesmo inode, ou cópia com a data)."""
        try:
            raw_info, info = os.stat(raw), os.stat(objeto)
        except FileNotFoundError:
            return False
        return os.path.samestat(raw_info, info) or (
            raw_info.st_size == info.st_size
            and raw_info.st_mtime_ns == info.st_mtime_ns
        )

    def _adopt_existing(
        self, objeto: Path, registro: Path, raw: Path, sha256: str
    ) -> StoreMode:
        """Objeto já presente: confere sem confiar só no tamanho."""
        info = os.lstat(objeto)
        if not stat.S_ISREG(info.st_mode):
            raise DepositConflict(f"o objeto {objeto} não é um arquivo regular")
        try:
            same = os.path.samestat(info, os.stat(raw))
        except FileNotFoundError:
            same = False
        if same:
            return "existente"
        record = _read_registro(registro)
        coherent = (
            record is not None
            and record["sha256"] == sha256
            and record["size"] == info.st_size
        )
        if coherent:
            return "existente"
        found = sha256_file(objeto)
        if found != sha256:
            raise DepositConflict(
                f"o objeto {objeto} tem o conteúdo {found}, não o {sha256} declarado"
            )
        return "existente"

    def _place(self, raw: Path, objeto: Path) -> StoreMode:
        try:
            os.link(raw, objeto)
        except OSError as error:
            if error.errno not in _LINK_UNAVAILABLE:
                raise
            return self._clone_or_copy(raw, objeto, error)
        return "hardlink"

    def _clone_or_copy(self, raw: Path, objeto: Path, cause: OSError) -> StoreMode:
        if self.recurso == "recusar":
            raise self._link_error(raw, objeto, cause, "recurso_deposito = recusar")
        tmp = _temp_beside(objeto)
        try:
            if self._try_reflink(raw, tmp):
                mode: StoreMode = "reflink"
            elif self.recurso == "copia":
                self._copy(raw, tmp)
                mode = "copia"
            else:
                raise self._link_error(
                    raw, objeto, cause, "o sistema de arquivos não faz reflink"
                )
            _preserve_times(raw, tmp)
            os.replace(tmp, objeto)
        finally:
            tmp.unlink(missing_ok=True)
        return mode

    def _try_reflink(self, raw: Path, tmp: Path) -> bool:
        with open(raw, "rb") as src, open(tmp, "wb") as dst:
            try:
                fcntl.ioctl(dst.fileno(), FICLONE, src.fileno())
            except OSError as error:
                if error.errno in _REFLINK_UNAVAILABLE:
                    return False
                raise
        return True

    @staticmethod
    def _copy(raw: Path, tmp: Path) -> None:
        shutil.copyfile(raw, tmp)
        with open(tmp, "rb") as handle:
            os.fsync(handle.fileno())

    @staticmethod
    def _link_error(
        raw: Path, objeto: Path, cause: OSError, why: str
    ) -> DepositLinkError:
        return DepositLinkError(
            f"não foi possível guardar {raw} no depósito {objeto.parent}: {why} "
            f"({errno.errorcode.get(cause.errno or 0, cause.errno)}); "
            f"bruto em {describe_mount(raw.parent)}, "
            f"depósito em {describe_mount(objeto.parent)}. Ponha as duas pastas no "
            "mesmo sistema de arquivos ou use dados.recurso_deposito = 'copia'"
        )

    def _link_sidecar(
        self,
        raw: Path,
        objeto: Path,
        original_path: str,
        *,
        relink: bool = True,
        sha256: str = "",
    ) -> Path | None:
        """Liga o sidecar do bruto ao do caminho; refaz se o inode mudou.

        Com ``relink`` falso o ``raw`` já é de outra versão e seu sidecar descreve
        outro conteúdo: o do caminho, se existir, fica como está, e só se cria um
        que falta quando o ``raw`` tem mesmo o conteúdo do objeto.
        """
        source = raw_sidecar_of(raw)
        target = sidecar_of(objeto, original_path)
        if not relink:
            if os.path.lexists(target):
                return target
            if sha256_file(raw) != sha256:
                return None
        try:
            source_info = os.stat(source)
        except FileNotFoundError:
            return target if os.path.lexists(target) else None
        try:
            if os.path.samestat(source_info, os.stat(target)):
                return target
        except FileNotFoundError:
            pass
        tmp = _temp_beside(target)
        try:
            try:
                os.link(source, tmp)
            except OSError as error:
                if error.errno not in _LINK_UNAVAILABLE:
                    raise
                # O sidecar é pequeno e só leitura: copiar não duplica o bruto.
                shutil.copyfile(source, tmp)
            os.replace(tmp, target)
        finally:
            tmp.unlink(missing_ok=True)
        return target

    # --- verify ----------------------------------------------------------------

    def verify(
        self,
        objeto: Path,
        registro: Path,
        ledger_size: int | None,
        ledger_sha: str,
        *,
        deep: bool = False,
        repair: bool = True,
    ) -> Verification:
        """Confere o objeto contra o registro local e o que o ledger diz.

        Com ``repair`` falso nada é gravado: nem o modo do objeto nem o registro.
        """
        try:
            info = os.lstat(objeto)
        except FileNotFoundError:
            return Verification("ausente", objeto, expected=ledger_sha)
        if not stat.S_ISREG(info.st_mode):
            return Verification(
                "adulterado", objeto, expected=ledger_sha, found="nao-regular"
            )
        mode_fixed = False
        if stat.S_IMODE(info.st_mode) & _WRITE_BITS:
            if repair:
                _drop_write(objeto)
            mode_fixed = True
        record = _read_registro(registro)
        needs_hash = deep or mode_fixed or record is None
        if record is not None and not needs_hash:
            needs_hash = (
                info.st_size != record["size"]
                or info.st_mtime_ns != record["mtime_ns"]
                or _moved(info, record)
                or record["sha256"] != ledger_sha
            )
        if ledger_size is not None and info.st_size != ledger_size:
            needs_hash = True
        if not needs_hash:
            return Verification("ok", objeto, expected=ledger_sha)
        found = sha256_file(objeto)
        if found != ledger_sha or (
            ledger_size is not None and info.st_size != ledger_size
        ):
            return Verification(
                "adulterado",
                objeto,
                expected=ledger_sha,
                found=found,
                rehashed=True,
                mode_fixed=mode_fixed,
            )
        if not repair:
            return Verification(
                "ok", objeto, expected=ledger_sha, rehashed=True, mode_fixed=mode_fixed
            )
        after = os.stat(objeto)
        base = dict(record) if record is not None else {}
        base.update(
            versao=REGISTRO_VERSION,
            sha256=ledger_sha,
            size=after.st_size,
            mtime_ns=after.st_mtime_ns,
            dev=after.st_dev,
            ino=after.st_ino,
            registrado_em=base.get("registrado_em") or _now(),
            modo=base.get("modo") or "existente",
            caminhos=_paths_of(record),
        )
        _write_registro(registro, base)
        return Verification(
            "ok", objeto, expected=ledger_sha, rehashed=True, mode_fixed=mode_fixed
        )

    # --- audit -----------------------------------------------------------------

    def objects_of(self, source: str) -> Iterator[Path]:
        """Objetos da fonte, sem registros, sidecars nem temporários."""
        root = self.source_dir(source)
        try:
            names = sorted(os.listdir(root))
        except FileNotFoundError:
            return
        for name in names:
            if not _OBJECT_NAME.match(name):
                continue
            if name.endswith(REGISTRO_SUFFIX) or _MANIFEST_NAME.search(name[64:]):
                continue
            yield root / name

    def audit(
        self, source: str, known: Mapping[str, int], *, repair: bool = True
    ) -> AuditResult:
        """Confere o conteúdo de todos os objetos; ``known`` é ``sha256 -> tamanho``.

        Com ``repair`` falso a auditoria só lê.
        """
        objects = ok = orphans = orphan_bytes = total = fixed = 0
        tampered: list[Verification] = []
        for objeto in self.objects_of(source):
            sha = objeto.name[:64]
            size = known.get(sha)
            result = self.verify(
                objeto, registro_of(objeto), size, sha, deep=True, repair=repair
            )
            objects += 1
            fixed += result.mode_fixed
            if result.status == "ok":
                ok += 1
            else:
                tampered.append(result)
            try:
                length = os.stat(objeto).st_size
            except FileNotFoundError:
                length = 0
            total += length
            if size is None:
                orphans += 1
                orphan_bytes += length
        return AuditResult(
            source=source,
            objects=objects,
            ok=ok,
            orphans=orphans,
            orphan_bytes=orphan_bytes,
            bytes=total,
            mode_fixed=fixed,
            tampered=tuple(tampered),
        )


def _preserve_times(raw: Path, copy: Path) -> None:
    info = os.stat(raw)
    os.utime(copy, ns=(info.st_atime_ns, info.st_mtime_ns))
