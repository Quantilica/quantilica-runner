"""Depósito por conteúdo: store, verify e audit."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import stat
from pathlib import Path
from typing import Any

import pytest

from quantilica.runner import deposit as deposit_module
from quantilica.runner.deposit import (
    Deposit,
    DepositConflict,
    DepositError,
    DepositLinkError,
    registro_of,
    sidecar_of,
)
from quantilica.runner.paths import probe_reflink

IS_ROOT = os.geteuid() == 0
needs_user = pytest.mark.skipif(IS_ROOT, reason="root não é barrado por permissão")

SOURCE = "fonte"


def sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


@pytest.fixture
def bruto(tmp_path: Path) -> Path:
    path = tmp_path / "bruto"
    (path / SOURCE).mkdir(parents=True)
    return path


def make_raw(
    bruto: Path, name: str, content: bytes, *, manifest: bytes | None = None
) -> Path:
    raw = bruto / SOURCE / name
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_bytes(content)
    if manifest is not None:
        Path(str(raw) + ".manifest.json").write_bytes(manifest)
    return raw


def forbid_link(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise OSError(errno.EXDEV, "cross-device")

    monkeypatch.setattr(deposit_module.os, "link", refuse)


def forbid_reflink(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise OSError(errno.EOPNOTSUPP, "sem reflink")

    monkeypatch.setattr(deposit_module.fcntl, "ioctl", refuse)


# --- store ----------------------------------------------------------------------


def test_store_hardlinks_and_drops_write(bruto: Path) -> None:
    content = b"a,b\n1,2\n"
    raw = make_raw(bruto, "x.csv", content, manifest=b'{"k": 1}')
    dep = Deposit(bruto)
    stored = dep.store(raw, f"{SOURCE}/x.csv", sha(content))
    assert stored.mode == "hardlink"
    assert stored.path == bruto / "_versoes" / SOURCE / f"{sha(content)}.csv"
    assert os.path.samestat(os.stat(raw), os.stat(stored.path))
    assert os.stat(stored.path).st_mode & 0o222 == 0
    record = json.loads(registro_of(stored.path).read_text())
    assert record["versao"] == 1
    assert record["sha256"] == sha(content)
    assert record["size"] == len(content)
    assert record["mtime_ns"] == os.stat(raw).st_mtime_ns
    assert record["modo"] == "hardlink"
    assert record["caminhos"] == [f"{SOURCE}/x.csv"]
    side = sidecar_of(stored.path, f"{SOURCE}/x.csv")
    assert side.read_bytes() == b'{"k": 1}'
    assert stored.sidecar == side


@needs_user
def test_rewrite_in_place_fails_but_replacement_keeps_object(bruto: Path) -> None:
    content = b"conteudo-original"
    raw = make_raw(bruto, "x.csv", content)
    stored = Deposit(bruto).store(raw, f"{SOURCE}/x.csv", sha(content))
    with pytest.raises(PermissionError):
        raw.write_bytes(b"outro")
    assert stored.path.read_bytes() == content

    tmp = raw.with_name("x.csv.tmp")
    tmp.write_bytes(b"conteudo-novo")
    os.replace(tmp, raw)
    assert raw.read_bytes() == b"conteudo-novo"
    assert stored.path.read_bytes() == content


@needs_user
def test_crash_between_link_and_chmod_is_healed(bruto: Path) -> None:
    content = b"dados"
    raw = make_raw(bruto, "x.csv", content)
    dep = Deposit(bruto)
    objeto = dep.object_path(f"{SOURCE}/x.csv", sha(content))
    objeto.parent.mkdir(parents=True)
    os.link(raw, objeto)  # a queda: ligado, ainda gravável, sem registro
    assert os.stat(objeto).st_mode & 0o222
    stored = dep.store(raw, f"{SOURCE}/x.csv", sha(content))
    assert stored.mode == "existente"
    assert os.stat(objeto).st_mode & 0o222 == 0
    assert os.stat(raw).st_mode & 0o222 == 0
    assert registro_of(objeto).exists()


def test_existing_without_registro_requires_hash(bruto: Path) -> None:
    good = b"conteudo-bom"
    other = b"conteudo-bad"
    assert len(good) == len(other)
    dep = Deposit(bruto)
    objeto = dep.object_path(f"{SOURCE}/x.csv", sha(good))
    objeto.parent.mkdir(parents=True)
    objeto.write_bytes(other)  # inode próprio, mesmo tamanho, conteúdo diferente
    raw = make_raw(bruto, "x.csv", good)
    with pytest.raises(DepositConflict):
        dep.store(raw, f"{SOURCE}/x.csv", sha(good))


def test_existing_without_registro_with_same_content_creates_it(bruto: Path) -> None:
    content = b"mesmo"
    dep = Deposit(bruto)
    objeto = dep.object_path(f"{SOURCE}/x.csv", sha(content))
    objeto.parent.mkdir(parents=True)
    objeto.write_bytes(content)
    raw = make_raw(bruto, "x.csv", content)
    stored = dep.store(raw, f"{SOURCE}/x.csv", sha(content))
    assert stored.mode == "existente"
    assert registro_of(objeto).exists()
    assert os.stat(objeto).st_mode & 0o222 == 0


def test_refetch_of_same_content_keeps_one_object(bruto: Path) -> None:
    content = b"estavel"
    dep = Deposit(bruto)
    raw = make_raw(bruto, "x.csv", content)
    first = dep.store(raw, f"{SOURCE}/x.csv", sha(content))
    tmp = raw.with_name("novo")
    tmp.write_bytes(content)
    os.replace(tmp, raw)
    second = dep.store(raw, f"{SOURCE}/x.csv", sha(content))
    assert second.mode == "existente"
    assert second.path == first.path
    assert not os.path.samestat(os.stat(raw), os.stat(second.path))


def test_two_paths_same_content_share_object_with_own_sidecars(bruto: Path) -> None:
    content = b"igual"
    dep = Deposit(bruto)
    a = make_raw(bruto, "a.csv", content, manifest=b'{"de": "a"}')
    b = make_raw(bruto, "sub/b.csv", content, manifest=b'{"de": "b"}')
    first = dep.store(a, f"{SOURCE}/a.csv", sha(content))
    second = dep.store(b, f"{SOURCE}/sub/b.csv", sha(content))
    assert first.path == second.path
    assert second.mode == "existente"
    side_a = sidecar_of(first.path, f"{SOURCE}/a.csv")
    side_b = sidecar_of(first.path, f"{SOURCE}/sub/b.csv")
    assert side_a != side_b
    assert side_a.read_bytes() == b'{"de": "a"}'
    assert side_b.read_bytes() == b'{"de": "b"}'
    record = json.loads(registro_of(first.path).read_text())
    assert record["caminhos"] == [f"{SOURCE}/a.csv", f"{SOURCE}/sub/b.csv"]


def test_sidecar_is_relinked_when_inode_changed(bruto: Path) -> None:
    content = b"dados"
    dep = Deposit(bruto)
    raw = make_raw(bruto, "x.csv", content, manifest=b"v1")
    stored = dep.store(raw, f"{SOURCE}/x.csv", sha(content))
    side = sidecar_of(stored.path, f"{SOURCE}/x.csv")
    assert side.read_bytes() == b"v1"
    manifest = Path(str(raw) + ".manifest.json")
    tmp = manifest.with_name("m.tmp")
    tmp.write_bytes(b"v2-enriquecido")
    os.replace(tmp, manifest)
    dep.store(raw, f"{SOURCE}/x.csv", sha(content))
    assert side.read_bytes() == b"v2-enriquecido"


def test_without_link_and_reflink_refuses(
    bruto: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"dados"
    raw = make_raw(bruto, "x.csv", content)
    forbid_link(monkeypatch)
    forbid_reflink(monkeypatch)
    with pytest.raises(DepositLinkError) as info:
        Deposit(bruto, "reflink").store(raw, f"{SOURCE}/x.csv", sha(content))
    assert info.value.exit_code == 78
    assert str(bruto) in str(info.value)
    assert not (bruto / "_versoes" / SOURCE / f"{sha(content)}.csv").exists()


def test_recusar_never_tries_reflink(
    bruto: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"dados"
    raw = make_raw(bruto, "x.csv", content)
    forbid_link(monkeypatch)

    def boom(*_a: Any, **_k: Any) -> None:
        raise AssertionError("não devia tentar reflink")

    monkeypatch.setattr(deposit_module.fcntl, "ioctl", boom)
    with pytest.raises(DepositLinkError):
        Deposit(bruto, "recusar").store(raw, f"{SOURCE}/x.csv", sha(content))


def test_copy_only_with_recurso_copia(
    bruto: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = b"copiado"
    raw = make_raw(bruto, "x.csv", content)
    os.utime(raw, ns=(1_000_000_000, 2_000_000_000))
    forbid_link(monkeypatch)
    forbid_reflink(monkeypatch)
    stored = Deposit(bruto, "copia").store(raw, f"{SOURCE}/x.csv", sha(content))
    assert stored.mode == "copia"
    assert stored.path.read_bytes() == content
    assert not os.path.samestat(os.stat(raw), os.stat(stored.path))
    assert os.stat(stored.path).st_mtime_ns == 2_000_000_000
    assert stat.S_IMODE(os.stat(stored.path).st_mode) & 0o222 == 0
    record = json.loads(registro_of(stored.path).read_text())
    assert record["modo"] == "copia"
    assert record["mtime_ns"] == 2_000_000_000
    assert list(stored.path.parent.glob(".tmp-*")) == []


def test_reflink_when_link_is_refused(
    bruto: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    probe_dir = tmp_path / "sonda"
    probe_dir.mkdir()
    if not probe_reflink(probe_dir, probe_dir).ok:
        pytest.skip("o sistema de arquivos da pasta temporária não faz reflink")
    content = b"clonado" * 1000
    raw = make_raw(bruto, "x.csv", content)
    forbid_link(monkeypatch)
    stored = Deposit(bruto, "reflink").store(raw, f"{SOURCE}/x.csv", sha(content))
    assert stored.mode == "reflink"
    assert stored.path.read_bytes() == content
    assert not os.path.samestat(os.stat(raw), os.stat(stored.path))
    assert os.stat(stored.path).st_mtime_ns == os.stat(raw).st_mtime_ns
    assert list(stored.path.parent.glob(".tmp-*")) == []


# --- verify ---------------------------------------------------------------------


def stored_object(bruto: Path, content: bytes = b"conteudo") -> tuple[Deposit, Path]:
    dep = Deposit(bruto)
    raw = make_raw(bruto, "x.csv", content)
    return dep, dep.store(raw, f"{SOURCE}/x.csv", sha(content)).path


def count_hashes(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    calls: list[Path] = []
    real = deposit_module.sha256_file

    def spy(path: Path) -> str:
        calls.append(path)
        return real(path)

    monkeypatch.setattr(deposit_module, "sha256_file", spy)
    return calls


def test_verify_ok_without_reading(
    bruto: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dep, objeto = stored_object(bruto)
    calls = count_hashes(monkeypatch)
    result = dep.verify(objeto, registro_of(objeto), 8, objeto.name[:64])
    assert result.ok
    assert not result.rehashed
    assert calls == []


def test_verify_deep_reads(bruto: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dep, objeto = stored_object(bruto)
    calls = count_hashes(monkeypatch)
    result = dep.verify(objeto, registro_of(objeto), 8, objeto.name[:64], deep=True)
    assert result.ok
    assert result.rehashed
    assert len(calls) == 1


def test_verify_writable_object_fixes_mode_and_forces_hash(bruto: Path) -> None:
    dep, objeto = stored_object(bruto)
    os.chmod(objeto, 0o644)
    result = dep.verify(objeto, registro_of(objeto), 8, objeto.name[:64])
    assert result.ok
    assert result.mode_fixed
    assert result.rehashed
    assert os.stat(objeto).st_mode & 0o222 == 0


@needs_user
def test_verify_rewritten_while_writable_is_refused(bruto: Path) -> None:
    dep, objeto = stored_object(bruto, b"conteudo")
    os.chmod(objeto, 0o644)
    info = os.stat(objeto)
    objeto.write_bytes(b"CONTEUDO")  # mesmo tamanho
    os.utime(objeto, ns=(info.st_atime_ns, info.st_mtime_ns))  # mesma data
    result = dep.verify(objeto, registro_of(objeto), 8, objeto.name[:64])
    assert result.status == "adulterado"
    assert result.mode_fixed
    assert result.found == sha(b"CONTEUDO")


def tamper(objeto: Path, content: bytes, mtime_ns: int | None) -> None:
    os.chmod(objeto, 0o644)
    info = os.stat(objeto)
    objeto.write_bytes(content)
    os.utime(
        objeto,
        ns=(info.st_atime_ns, info.st_mtime_ns if mtime_ns is None else mtime_ns),
    )
    os.chmod(objeto, 0o444)


@pytest.mark.parametrize(
    ("content", "mtime_ns"),
    [
        pytest.param(b"conteudo-maior", None, id="tamanho-diferente"),
        pytest.param(b"CONTEUDO", 1_234_567_890, id="data-diferente"),
        pytest.param(b"curto", 1_234_567_890, id="tamanho-e-data"),
    ],
)
def test_verify_tampered_is_refused(
    bruto: Path, content: bytes, mtime_ns: int | None
) -> None:
    dep, objeto = stored_object(bruto, b"conteudo")
    tamper(objeto, content, mtime_ns)
    result = dep.verify(objeto, registro_of(objeto), 8, sha(b"conteudo"))
    assert result.status == "adulterado"
    assert result.expected == sha(b"conteudo")
    assert result.found == sha(content)


def test_verify_ledger_size_mismatch_hashes(
    bruto: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dep, objeto = stored_object(bruto)
    calls = count_hashes(monkeypatch)
    result = dep.verify(objeto, registro_of(objeto), 999, objeto.name[:64])
    assert result.status == "adulterado"
    assert len(calls) == 1


def test_verify_date_changed_but_content_intact_updates_registro(bruto: Path) -> None:
    dep, objeto = stored_object(bruto)
    os.utime(objeto, ns=(5_000_000_000, 5_000_000_000))
    result = dep.verify(objeto, registro_of(objeto), 8, objeto.name[:64])
    assert result.ok
    assert result.rehashed
    assert json.loads(registro_of(objeto).read_text())["mtime_ns"] == 5_000_000_000


def test_verify_missing_object(bruto: Path) -> None:
    dep = Deposit(bruto)
    objeto = bruto / "_versoes" / SOURCE / ("0" * 64 + ".csv")
    assert dep.verify(objeto, registro_of(objeto), 1, "0" * 64).status == "ausente"


def test_verify_without_registro_hashes_and_recreates(
    bruto: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dep, objeto = stored_object(bruto)
    registro_of(objeto).unlink()
    calls = count_hashes(monkeypatch)
    result = dep.verify(objeto, registro_of(objeto), 8, objeto.name[:64])
    assert result.ok
    assert len(calls) == 1
    assert registro_of(objeto).exists()


# --- audit ----------------------------------------------------------------------


def test_audit_counts_orphans_and_sizes(bruto: Path) -> None:
    dep = Deposit(bruto)
    contents = {"a.csv": b"aaaa", "b.csv": b"bbbbbb", "c.csv": b"cc"}
    for name, content in contents.items():
        raw = make_raw(bruto, name, content, manifest=b"{}")
        dep.store(raw, f"{SOURCE}/{name}", sha(content))
    known = {sha(contents["a.csv"]): 4, sha(contents["b.csv"]): 6}
    result = dep.audit(SOURCE, known)
    assert result.objects == 3
    assert result.ok == 3
    assert result.orphans == 1
    assert result.orphan_bytes == 2
    assert result.bytes == 12
    assert result.clean


def test_audit_reports_tampered(bruto: Path) -> None:
    dep, objeto = stored_object(bruto, b"conteudo")
    tamper(objeto, b"CONTEUDO", None)
    result = dep.audit(SOURCE, {sha(b"conteudo"): 8})
    assert not result.clean
    assert [v.path for v in result.tampered] == [objeto]


def test_audit_of_missing_source_is_empty(bruto: Path) -> None:
    result = Deposit(bruto).audit("inexistente", {})
    assert result.objects == 0
    assert result.clean


def test_audit_ignores_auxiliary_files(bruto: Path) -> None:
    dep, objeto = stored_object(bruto)
    (objeto.parent / ".tmp-1-abcd-x").write_bytes(b"lixo")
    result = dep.audit(SOURCE, {objeto.name[:64]: 8})
    assert result.objects == 1


# --- conteúdo trocado, inode trocado, caminhos, symlink ---------------------------


def test_store_refuses_a_raw_swapped_after_the_hash(bruto: Path) -> None:
    raw = make_raw(bruto, "x.csv", b"BBBB")
    dep = Deposit(bruto)
    with pytest.raises(DepositConflict):
        dep.store(raw, f"{SOURCE}/x.csv", sha(b"AAAA"))
    assert not os.path.lexists(dep.object_path(f"{SOURCE}/x.csv", sha(b"AAAA")))


def test_verify_notices_a_replaced_inode_with_same_size_mode_and_date(
    bruto: Path,
) -> None:
    content = b"original"
    dep, objeto = stored_object(bruto, content)
    info = os.stat(objeto)
    other = objeto.with_name("substituto")
    other.write_bytes(b"adultera")
    os.chmod(other, 0o444)
    os.utime(other, ns=(info.st_atime_ns, info.st_mtime_ns))
    os.replace(other, objeto)
    result = dep.verify(objeto, registro_of(objeto), 8, sha(content))
    assert result.status == "adulterado"
    assert result.rehashed


def test_verify_accepts_a_restored_inode_with_intact_content(bruto: Path) -> None:
    content = b"original"
    dep, objeto = stored_object(bruto, content)
    info = os.stat(objeto)
    other = objeto.with_name("copia")
    other.write_bytes(content)
    os.chmod(other, 0o444)
    os.utime(other, ns=(info.st_atime_ns, info.st_mtime_ns))
    os.replace(other, objeto)
    result = dep.verify(objeto, registro_of(objeto), 8, sha(content))
    assert result.status == "ok"
    assert result.rehashed
    assert dep.verify(objeto, registro_of(objeto), 8, sha(content)).rehashed is False


def test_a_resent_batch_keeps_the_sidecar_of_the_old_version(bruto: Path) -> None:
    dep = Deposit(bruto)
    raw = make_raw(bruto, "x.csv", b"v1", manifest=b'{"v": 1}')
    stored = dep.store(raw, f"{SOURCE}/x.csv", sha(b"v1"))
    for name, data in (("x.csv", b"v2"), ("x.csv.manifest.json", b'{"v": 2}')):
        tmp = raw.with_name("tmp")
        tmp.write_bytes(data)
        os.replace(tmp, raw.with_name(name))
    dep.store(raw, f"{SOURCE}/x.csv", sha(b"v1"))
    assert sidecar_of(stored.path, f"{SOURCE}/x.csv").read_bytes() == b'{"v": 1}'


@pytest.mark.parametrize(
    ("path", "digest"),
    [
        ("f/z.csv", "../../../ESC"),
        ("f/z.csv", "A" * 64),
        ("../z.csv", "a" * 64),
        ("/etc/x", "a" * 64),
        ("f/../z.csv", "a" * 64),
        ("", "a" * 64),
    ],
)
def test_the_deposit_refuses_paths_and_digests_that_escape(
    bruto: Path, path: str, digest: str
) -> None:
    with pytest.raises(DepositError):
        Deposit(bruto).object_path(path, digest)


def test_a_symlink_object_is_tampered_and_not_adopted(bruto: Path) -> None:
    content = b"conteudo"
    raw = make_raw(bruto, "w.csv", content)
    dep = Deposit(bruto)
    objeto = dep.object_path(f"{SOURCE}/w.csv", sha(content))
    objeto.parent.mkdir(parents=True)
    os.symlink(raw, objeto)
    assert dep.verify(objeto, registro_of(objeto), 8, sha(content)).status == (
        "adulterado"
    )
    with pytest.raises(DepositConflict):
        dep.store(raw, f"{SOURCE}/w.csv", sha(content))
    assert os.path.islink(objeto)


def test_read_only_audit_writes_nothing(bruto: Path) -> None:
    content = b"conteudo"
    dep, objeto = stored_object(bruto, content)
    registro = registro_of(objeto)
    os.chmod(objeto, 0o644)
    registro.unlink()
    result = dep.audit(SOURCE, {sha(content): len(content)}, repair=False)
    assert result.clean
    assert stat.S_IMODE(os.stat(objeto).st_mode) == 0o644
    assert not registro.exists()
    dep.audit(SOURCE, {sha(content): len(content)})
    assert stat.S_IMODE(os.stat(objeto).st_mode) == 0o444
    assert registro.exists()
