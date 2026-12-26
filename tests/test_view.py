"""Visão por hardlink: origem por SHA, adoção, pendentes, limpeza e recusas."""

from __future__ import annotations

import errno
import hashlib
import os
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from quantilica.core.ledger import pairs_signature

from quantilica.runner import view as view_module
from quantilica.runner.deposit import Deposit, sidecar_of
from quantilica.runner.ledgerapi import CurrentListing, CurrentVersion
from quantilica.runner.locks import HeldSourceLock, LockNotHeld, SourceLock
from quantilica.runner.paths import Folders
from quantilica.runner.view import ViewLinkError, ViewSourceError, build_view

SOURCE = "fonte"


def sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


@dataclass
class FakeAccess:
    items: list[CurrentVersion]

    def current(self, source: str) -> CurrentListing:
        return CurrentListing(source, "plano", tuple(self.items))


def version(
    name: str, content: bytes, *, issue: str | None = None, vid: int = 1
) -> CurrentVersion:
    return CurrentVersion(
        path=f"{SOURCE}/{name}",
        sha256=sha(content),
        size_bytes=len(content),
        source_id=SOURCE,
        dataset_id="d",
        version_id=vid,
        gdrive_path=None if issue else "x",
        gdrive_issue=issue,
    )


@pytest.fixture
def dados(tmp_path: Path) -> Path:
    return tmp_path / "dados"


@pytest.fixture
def folders(dados: Path) -> Folders:
    return Folders(
        pasta=dados,
        bruto=dados / "bruto",
        trabalho=dados / "trabalho",
        lake=dados / "lake",
        ledger=dados / "ledger",
        travas=dados / "travas",
        estado=dados / "estado",
        geracoes=dados / "geracoes",
    )


@pytest.fixture
def lock(folders: Folders) -> Iterator[HeldSourceLock]:
    held = SourceLock(folders, SOURCE, command="teste").acquire()
    assert isinstance(held, HeldSourceLock)
    try:
        yield held
    finally:
        held.release()


@pytest.fixture
def deposit(folders: Folders) -> Deposit:
    (folders.bruto / SOURCE).mkdir(parents=True)
    return Deposit(folders.bruto)


def put_raw(
    folders: Folders, name: str, content: bytes, manifest: bytes | None = None
) -> Path:
    raw = folders.bruto / SOURCE / name
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_bytes(content)
    if manifest is not None:
        Path(str(raw) + ".manifest.json").write_bytes(manifest)
    return raw


def stored(deposit: Deposit, folders: Folders, name: str, content: bytes) -> Path:
    raw = put_raw(folders, name, content, manifest=b'{"de": "' + name.encode() + b'"}')
    return deposit.store(raw, f"{SOURCE}/{name}", sha(content)).path


def run(
    folders: Folders,
    deposit: Deposit,
    lock: HeldSourceLock,
    items: list[CurrentVersion],
    **kw: object,
) -> view_module.ViewReport:
    return build_view(
        FakeAccess(items),
        deposit,
        folders.bruto,
        folders.view_root,
        SOURCE,
        lock,
        **kw,  # type: ignore[arg-type]
    )


def test_links_deposit_objects_and_sidecars_without_doubling_the_source(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    objeto = stored(deposit, folders, "sub/a.csv", b"conteudo")
    report = run(folders, deposit, lock, [version("sub/a.csv", b"conteudo")])
    link = folders.view_root / SOURCE / "sub" / "a.csv"
    assert link.is_file() and not link.is_symlink()
    assert os.path.samestat(os.stat(link), os.stat(objeto))
    assert not (folders.view_root / SOURCE / SOURCE).exists()
    side = Path(str(link) + ".manifest.json")
    assert os.path.samestat(
        os.stat(side), os.stat(sidecar_of(objeto, f"{SOURCE}/sub/a.csv"))
    )
    assert (report.count, report.linked, report.kept) == (1, 1, 0)
    assert report.bytes == len(b"conteudo")
    assert report.complete


def test_signature_covers_only_linked_items_and_pending_is_counted(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    stored(deposit, folders, "a.csv", b"aa")
    items = [
        version("a.csv", b"aa"),
        version("b.csv", b"bb", issue="not-verified"),
        version("c.csv", b"cc", issue="reused"),
    ]
    report = run(folders, deposit, lock, items)
    assert report.pending == 2
    assert report.count == 1
    assert report.signature == pairs_signature([(f"{SOURCE}/a.csv", sha(b"aa"))])
    assert not (folders.view_root / SOURCE / "b.csv").exists()


def test_second_run_keeps_links(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    stored(deposit, folders, "a.csv", b"aa")
    items = [version("a.csv", b"aa")]
    first = run(folders, deposit, lock, items)
    second = run(folders, deposit, lock, items)
    assert (second.linked, second.kept) == (0, 1)
    assert second.signature == first.signature


def test_current_version_that_is_not_the_last_of_the_path(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    old = b"versao vigente"
    stored(deposit, folders, "x.csv", old)
    # a mais nova do caminho foi excluída, mas é o que está em bruto/<caminho>
    novo = folders.bruto / SOURCE / "novo.tmp"
    novo.write_bytes(b"versao excluida mais nova")
    os.replace(novo, folders.bruto / SOURCE / "x.csv")
    report = run(folders, deposit, lock, [version("x.csv", old)])
    assert report.complete
    assert (folders.view_root / SOURCE / "x.csv").read_bytes() == old


def test_adopts_the_direct_path_when_the_object_is_missing(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    content = b"importado"
    put_raw(folders, "i.csv", content)
    report = run(folders, deposit, lock, [version("i.csv", content)])
    assert report.adopted == 1 and report.hashed == 1 and report.complete
    assert deposit.object_path(f"{SOURCE}/i.csv", sha(content)).exists()


def test_direct_path_of_another_version_is_missing(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    put_raw(folders, "i.csv", b"outra versao!")
    report = run(folders, deposit, lock, [version("i.csv", b"versao vigente")])
    assert report.missing == (f"{SOURCE}/i.csv",)
    assert not report.complete
    assert report.count == 0
    assert not deposit.object_path(f"{SOURCE}/i.csv", sha(b"versao vigente")).exists()


def test_direct_path_with_same_size_but_other_content_is_missing(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    put_raw(folders, "i.csv", b"aaaa")
    report = run(folders, deposit, lock, [version("i.csv", b"bbbb")])
    assert report.missing == (f"{SOURCE}/i.csv",)


def test_adoption_can_be_turned_off(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    put_raw(folders, "i.csv", b"xx")
    report = run(folders, deposit, lock, [version("i.csv", b"xx")], adopt_direct=False)
    assert report.missing == (f"{SOURCE}/i.csv",)


def test_nothing_anywhere_is_missing(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    report = run(folders, deposit, lock, [version("n.csv", b"nada")])
    assert report.missing == (f"{SOURCE}/n.csv",)


def test_tampered_object_is_reported_and_not_linked(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    objeto = stored(deposit, folders, "a.csv", b"original")
    # regravação por substituição: inode novo, mesmo tamanho, outro conteúdo
    tmp = objeto.with_name("tmp-troca")
    tmp.write_bytes(b"adulterad")
    os.replace(tmp, objeto)
    report = run(folders, deposit, lock, [version("a.csv", b"original")])
    assert report.tampered == (f"{SOURCE}/a.csv",)
    assert not report.complete
    assert not (folders.view_root / SOURCE / "a.csv").exists()


def test_clean_removes_only_what_is_not_current_inside_the_source(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    stored(deposit, folders, "a.csv", b"aa")
    view = folders.view_root / SOURCE
    (view / "velho").mkdir(parents=True)
    (view / "velho" / "z.csv").write_bytes(b"z")
    (view / "velho" / "z.csv.manifest.json").write_bytes(b"{}")
    (view / "vazia" / "mais").mkdir(parents=True)
    outra = folders.view_root / "outra" / "k.csv"
    outra.parent.mkdir(parents=True)
    outra.write_bytes(b"k")
    report = run(folders, deposit, lock, [version("a.csv", b"aa")])
    assert report.removed == 2
    assert not (view / "velho").exists() and not (view / "vazia").exists()
    assert (view / "a.csv").exists()
    assert outra.exists()


def test_clean_removes_symlinks_and_stale_sidecars(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    objeto = stored(deposit, folders, "a.csv", b"aa")
    view = folders.view_root / SOURCE
    view.mkdir(parents=True)
    (view / "s.csv").symlink_to(objeto)
    run(folders, deposit, lock, [version("a.csv", b"aa")])
    assert not os.path.lexists(view / "s.csv")


def test_replaces_a_link_that_points_at_another_inode(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    objeto = stored(deposit, folders, "a.csv", b"novo")
    view = folders.view_root / SOURCE
    view.mkdir(parents=True)
    (view / "a.csv").write_bytes(b"velho")
    report = run(folders, deposit, lock, [version("a.csv", b"novo")])
    assert report.linked == 1
    assert os.path.samestat(os.stat(view / "a.csv"), os.stat(objeto))


def test_never_falls_back_to_symlink_or_copy(
    folders: Folders,
    deposit: Deposit,
    lock: HeldSourceLock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stored(deposit, folders, "a.csv", b"aa")

    def refuse(*_a: object, **_k: object) -> None:
        raise OSError(errno.EXDEV, "cross-device")

    monkeypatch.setattr(view_module.os, "link", refuse)
    with pytest.raises(ViewLinkError) as caught:
        run(folders, deposit, lock, [version("a.csv", b"aa")])
    assert caught.value.exit_code == 78
    assert "mesmo sistema de arquivos" in str(caught.value)
    assert not os.path.lexists(folders.view_root / SOURCE / "a.csv")
    assert not list((folders.view_root).rglob("*.csv"))


def test_requires_the_source_lock(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    lock.release()
    with pytest.raises(LockNotHeld):
        run(folders, deposit, lock, [])


def test_source_with_other_subdir_is_refused(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    with pytest.raises(ViewSourceError):
        run(folders, deposit, lock, [], subdir="outra")


def test_path_with_other_first_segment_is_refused(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    item = CurrentVersion(
        path="outra/a.csv",
        sha256=sha(b"a"),
        size_bytes=1,
        source_id=SOURCE,
        dataset_id="d",
        version_id=1,
        gdrive_path="x",
    )
    with pytest.raises(ViewSourceError):
        run(folders, deposit, lock, [item])


@pytest.mark.parametrize("bad", ["fonte/../x", "/abs/x", "fonte"])
def test_unsafe_paths_are_refused(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock, bad: str
) -> None:
    item = CurrentVersion(
        path=bad,
        sha256=sha(b"a"),
        size_bytes=1,
        source_id=SOURCE,
        dataset_id="d",
        version_id=1,
        gdrive_path="x",
    )
    with pytest.raises(ViewSourceError):
        run(folders, deposit, lock, [item])


def test_empty_listing_empties_the_view(
    folders: Folders, deposit: Deposit, lock: HeldSourceLock
) -> None:
    stored(deposit, folders, "a.csv", b"aa")
    run(folders, deposit, lock, [version("a.csv", b"aa")])
    report = run(folders, deposit, lock, [])
    assert report.count == 0 and report.removed >= 1
    assert not list((folders.view_root / SOURCE).rglob("*.csv"))
