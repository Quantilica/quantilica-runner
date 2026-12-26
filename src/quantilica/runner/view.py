"""Visão das versões vigentes de uma fonte, por hardlink.

A visão é a pasta que o build lê: cada versão vigente e verificada aparece em
``<visao>/<caminho do ledger>`` como outro nome do mesmo inode do objeto guardado no
depósito, junto do sidecar do caminho. O caminho do ledger já traz a fonte como
primeiro segmento; por isso a visão não acrescenta outra pasta.

Não há recuo: nunca se grava link simbólico nem cópia. Quando o hardlink não é
possível, o erro diz quais pastas não se ligam.
"""

from __future__ import annotations

import errno
import os
import secrets
import stat
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Protocol

from quantilica.core.ledger import pairs_signature

from quantilica.runner.deposit import (
    Deposit,
    registro_of,
    sha256_file,
    sidecar_of,
)
from quantilica.runner.locks import HeldSourceLock
from quantilica.runner.paths import describe_mount

EXIT_CONFIG = 78

#: Erros de ``link`` que dizem "estas duas pastas não se ligam".
_LINK_UNAVAILABLE = {errno.EXDEV, errno.EPERM, errno.EMLINK, errno.ENOTSUP}


class ViewError(Exception):
    """Base dos erros da visão."""


class ViewLinkError(ViewError):
    """O depósito e a visão não se ligam por hardlink."""

    exit_code = EXIT_CONFIG


class ViewSourceError(ViewError):
    """A fonte, a subpasta do bruto e o primeiro segmento do caminho não coincidem."""

    exit_code = EXIT_CONFIG


class CurrentItem(Protocol):
    """O que a visão lê de cada versão vigente."""

    @property
    def path(self) -> str: ...
    @property
    def sha256(self) -> str: ...
    @property
    def size_bytes(self) -> int | None: ...
    @property
    def gdrive_issue(self) -> str | None: ...


class CurrentListingLike(Protocol):
    @property
    def items(self) -> Sequence[CurrentItem]: ...


class ViewAccess(Protocol):
    """A parte do acesso ao ledger que a visão usa."""

    def current(self, source: str) -> CurrentListingLike: ...


@dataclass(frozen=True)
class ViewReport:
    """O que a montagem da visão fez e o que ficou de fora."""

    #: ``pairs_signature`` só dos itens ligados; não é a assinatura do plano.
    signature: str
    #: Itens ligados na visão.
    count: int
    #: Itens cujo nome novo foi criado ou trocado nesta montagem.
    linked: int
    #: Itens que já estavam ligados ao mesmo inode.
    kept: int
    #: Arquivos removidos da pasta da fonte por não serem vigentes.
    removed: int
    #: Versões vigentes ainda não verificadas, deixadas de fora.
    pending: int
    #: Caminhos sem objeto no depósito nem arquivo equivalente no bruto.
    missing: tuple[str, ...] = ()
    #: Caminhos cujo objeto guardado não tem o conteúdo do ledger.
    tampered: tuple[str, ...] = ()
    #: Objetos de que o conteúdo foi lido inteiro para conferir.
    hashed: int = 0
    #: Bytes dos objetos ligados.
    bytes: int = 0
    #: Objetos adotados do caminho direto do bruto.
    adopted: int = 0

    @property
    def complete(self) -> bool:
        """Verdadeiro quando nenhum item vigente e verificado ficou de fora."""
        return not self.missing and not self.tampered


def _safe_path(source: str, original: str) -> PurePosixPath:
    path = PurePosixPath(original)
    if path.is_absolute() or ".." in path.parts or len(path.parts) < 2:
        raise ViewSourceError(
            f"caminho inválido no ledger para a fonte {source}: {original!r}"
        )
    if path.parts[0] != source:
        raise ViewSourceError(
            f"o caminho {original!r} começa em {path.parts[0]!r}, não na fonte "
            f"{source!r}: a fonte, a subpasta do bruto e o primeiro segmento do "
            "caminho precisam ter o mesmo nome"
        )
    return path


def _link_error(target: Path, link: Path, cause: OSError) -> ViewLinkError:
    return ViewLinkError(
        f"não foi possível ligar {target} em {link}: "
        f"{errno.errorcode.get(cause.errno or 0, cause.errno)}; "
        f"depósito em {describe_mount(target.parent)}, "
        f"visão em {describe_mount(link.parent)}. As duas pastas precisam estar no "
        "mesmo sistema de arquivos: a visão não recua para link simbólico nem cópia"
    )


def _place(target: Path, link: Path) -> bool:
    """Faz de ``link`` outro nome de ``target``. Devolve ``False`` se já era."""
    link.parent.mkdir(parents=True, exist_ok=True)
    try:
        if os.path.samestat(os.stat(target), os.lstat(link)):
            return False
    except FileNotFoundError:
        pass
    tmp = link.with_name(f".tmp-{os.getpid()}-{secrets.token_hex(4)}-{link.name}")
    try:
        try:
            os.link(target, tmp)
        except OSError as error:
            if error.errno in _LINK_UNAVAILABLE:
                raise _link_error(target, link, error) from error
            raise
        os.replace(tmp, link)
    finally:
        tmp.unlink(missing_ok=True)
    return True


def _clean(folder: Path, wanted: set[Path]) -> int:
    """Remove de ``folder`` o que não está em ``wanted``; conta os arquivos tirados."""
    removed = 0
    if not folder.is_dir() or folder.is_symlink():
        return 0
    for current, dirs, files in os.walk(folder, topdown=False):
        base = Path(current)
        for name in files:
            entry = base / name
            if entry not in wanted:
                entry.unlink(missing_ok=True)
                removed += 1
        for name in dirs:
            entry = base / name
            if entry.is_symlink():
                entry.unlink(missing_ok=True)
                removed += 1
            else:
                try:
                    entry.rmdir()
                except OSError:
                    pass
    return removed


def _object_for(
    item: CurrentItem,
    deposit: Deposit,
    bruto: Path,
    adopt_direct: bool,
) -> tuple[str, Path | None, bool, bool]:
    """``(estado, objeto, leu_o_conteúdo, adotou)``; estado: ok, ausente, adulterado."""
    objeto = deposit.object_path(item.path, item.sha256)
    hashed = False
    if os.path.lexists(objeto):
        result = deposit.verify(
            objeto, registro_of(objeto), item.size_bytes, item.sha256
        )
        if result.status == "ok":
            return "ok", objeto, result.rehashed, False
        if result.status == "adulterado":
            return "adulterado", None, result.rehashed, False
    if not adopt_direct:
        return "ausente", None, hashed, False
    direct = bruto / item.path
    try:
        info = os.stat(direct)
    except OSError:
        return "ausente", None, hashed, False
    if not stat.S_ISREG(info.st_mode):
        return "ausente", None, hashed, False
    if item.size_bytes is not None and info.st_size != item.size_bytes:
        return "ausente", None, hashed, False
    if sha256_file(direct) != item.sha256:
        # O arquivo do caminho é de outra versão: o objeto desta não existe.
        return "ausente", None, True, False
    stored = deposit.store(direct, item.path, item.sha256)
    return "ok", stored.path, True, True


def build_view(
    access: ViewAccess,
    deposit: Deposit,
    bruto: Path,
    view_root: Path,
    fonte: str,
    lock: HeldSourceLock,
    *,
    adopt_direct: bool = True,
    subdir: str | None = None,
) -> ViewReport:
    """Monta ``view_root/<caminho>`` com as versões vigentes e verificadas de ``fonte``.

    ``bruto`` é a raiz do bruto (a mesma do depósito) e ``view_root`` a pasta que o
    build recebe como entrada. ``subdir`` é a subpasta do bruto da fonte, quando o
    chamador a conhece: se difere do id, a fonte é recusada.
    """
    lock.require_held()
    if subdir is not None and subdir != fonte:
        raise ViewSourceError(
            f"a subpasta do bruto {subdir!r} difere do id da fonte {fonte!r}"
        )
    listing = access.current(fonte)
    pending = 0
    missing: list[str] = []
    tampered: list[str] = []
    pairs: list[tuple[str, str]] = []
    wanted: set[Path] = set()
    linked = kept = hashed = adopted = total = 0
    fonte_dir = view_root / fonte
    for item in listing.items:
        relative = _safe_path(fonte, item.path)
        if item.gdrive_issue is not None:
            pending += 1
            continue
        state, objeto, read, was_adopted = _object_for(
            item, deposit, bruto, adopt_direct
        )
        hashed += read
        adopted += was_adopted
        if state == "adulterado":
            tampered.append(item.path)
            continue
        if objeto is None:
            missing.append(item.path)
            continue
        lock.require_held()
        link = view_root / relative
        if _place(objeto, link):
            linked += 1
        else:
            kept += 1
        wanted.add(link)
        sidecar = sidecar_of(objeto, item.path)
        if os.path.lexists(sidecar):
            wanted.add(link.with_name(link.name + ".manifest.json"))
            _place(sidecar, link.with_name(link.name + ".manifest.json"))
        pairs.append((item.path, item.sha256))
        total += os.stat(objeto).st_size
    lock.require_held()
    removed = _clean(fonte_dir, wanted)
    return ViewReport(
        signature=pairs_signature(pairs),
        count=len(pairs),
        linked=linked,
        kept=kept,
        removed=removed,
        pending=pending,
        missing=tuple(missing),
        tampered=tuple(tampered),
        hashed=hashed,
        bytes=total,
        adopted=adopted,
    )
