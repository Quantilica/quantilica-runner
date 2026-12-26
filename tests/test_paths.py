"""Pastas do cliente e sondas de ligação por tentativa real."""

from __future__ import annotations

import errno
import os
from pathlib import Path
from typing import Any

import pytest

from quantilica.runner import paths
from quantilica.runner.config import parse_config
from quantilica.runner.paths import (
    PROBE_PREFIX,
    Folders,
    describe_mount,
    ensure_folders,
    probe_hardlink,
    probe_reflink,
    probe_source_links,
    sweep_stale_probes,
)


@pytest.fixture
def folders(tmp_path: Path) -> Folders:
    cfg = parse_config({"versao": 1, "dados": {"pasta": str(tmp_path / "dados")}})
    return Folders.from_config(cfg)


def listing(*roots: Path) -> list[str]:
    return sorted(str(p) for root in roots for p in root.rglob("*") if p.is_file())


def refuse_link(code: int) -> Any:
    def fake(src: Any, dst: Any, **kwargs: Any) -> None:
        raise OSError(code, os.strerror(code))

    return fake


# --- Folders -------------------------------------------------------------------


def test_folders_resolve_every_location_of_the_layout(
    folders: Folders, tmp_path: Path
) -> None:
    base = tmp_path / "dados"
    assert folders.bruto == base / "bruto"
    assert folders.raw("rtn") == base / "bruto" / "rtn"
    assert folders.deposit("rtn") == base / "bruto" / "_versoes" / "rtn"
    assert folders.view("rtn") == base / "trabalho" / "visao" / "rtn"
    assert folders.scratch("rtn") == base / "trabalho" / "scratch" / "rtn"
    assert folders.lake_of("rtn") == base / "lake" / "rtn"
    assert folders.ledger_db == base / "ledger" / "ledger.db"
    assert folders.ledger_key == base / "ledger" / "ledger.key"
    assert folders.ledger_copies == base / "ledger" / "copias"
    assert folders.round_lock == base / "travas" / "rodada.lock"
    assert folders.updating_lock == base / "travas" / "atualizando.lock"
    assert folders.source_lock("rtn") == base / "travas" / "fontes" / "rtn.lock"
    assert folders.source_meta("rtn") == base / "travas" / "fontes" / "rtn.meta"
    assert (
        folders.pool_slot("heavy-io", 1)
        == base / "travas" / "pools" / "heavy-io" / "slot_1.lock"
    )
    assert (
        folders.retry_counter("rtn", "20261226")
        == base / "travas" / "repeticoes" / "rtn_20261226.n"
    )
    assert (
        folders.active_round("rtn")
        == base / "estado" / "rodadas" / "rtn" / "ativa.json"
    )
    assert folders.build_runs("rtn") == base / "estado" / "rodadas" / "rtn" / "build"
    assert folders.summaries("rtn") == base / "estado" / "rodadas" / "rtn" / "resumos"
    assert folders.last_end("rtn") == base / "estado" / "rodadas" / "rtn" / "ultimo_fim"
    assert folders.history == base / "estado" / "historico.jsonl"
    assert folders.build_state("rtn") == base / "estado" / "build" / "rtn.json"
    assert (
        folders.rebuild_request("rtn") == base / "estado" / "reconstrucao" / "rtn.json"
    )
    assert folders.logs("rtn") == base / "estado" / "logs" / "rtn"
    assert folders.failure_logs == base / "estado" / "logs" / "falhas"
    assert folders.current_generation == base / "geracoes" / "atual"


def test_folders_follow_overridden_data_folders(tmp_path: Path) -> None:
    cfg = parse_config(
        {
            "versao": 1,
            "dados": {
                "pasta": str(tmp_path / "a"),
                "bruto": str(tmp_path / "b"),
                "trabalho": str(tmp_path / "t"),
                "lake": str(tmp_path / "l"),
            },
        }
    )
    folders = Folders.from_config(cfg)
    assert folders.raw("x") == tmp_path / "b" / "x"
    assert folders.view("x") == tmp_path / "t" / "visao" / "x"
    assert folders.lake_of("x") == tmp_path / "l" / "x"
    assert folders.ledger == tmp_path / "a" / "ledger"


def test_ensure_folders_creates_the_tree_and_is_idempotent(folders: Folders) -> None:
    ensure_folders(folders, ["rtn"])
    ensure_folders(folders, ["rtn"])
    for path in (
        folders.raw("rtn"),
        folders.deposit("rtn"),
        folders.view("rtn"),
        folders.scratch("rtn"),
        folders.lake_of("rtn"),
        folders.summaries("rtn"),
        folders.logs("rtn"),
        folders.failure_logs,
        folders.geracoes,
        folders.source_lock("rtn").parent,
        folders.pool_slot("heavy-io", 0).parent.parent,
    ):
        assert path.is_dir(), path
    assert folders.ledger.stat().st_mode & 0o777 == 0o700


# --- probe_hardlink ------------------------------------------------------------


def test_probe_hardlink_ok_leaves_nothing(tmp_path: Path) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    result = probe_hardlink(a, b)
    assert result.ok and result.errno is None
    assert listing(a, b) == []


@pytest.mark.parametrize(
    "code", [errno.EXDEV, errno.EPERM, errno.EMLINK, errno.ENOTSUP]
)
def test_probe_hardlink_refuses_simulated_errors_and_leaves_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    monkeypatch.setattr(os, "link", refuse_link(code))
    result = probe_hardlink(a, b)
    assert not result.ok
    assert result.errno == code
    assert "recusado" in result.reason
    assert listing(a, b) == []


def test_probe_hardlink_reason_names_the_errno(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    monkeypatch.setattr(os, "link", refuse_link(errno.EXDEV))
    assert "EXDEV" in probe_hardlink(a, b).reason


def test_probe_hardlink_raises_unexpected_errors_and_cleans_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    monkeypatch.setattr(os, "link", refuse_link(errno.EIO))
    with pytest.raises(OSError):
        probe_hardlink(a, b)
    assert listing(a, b) == []


def test_probe_hardlink_missing_folder_raises(tmp_path: Path) -> None:
    with pytest.raises(OSError):
        probe_hardlink(tmp_path / "nao-existe", tmp_path)


def test_describe_mount_picks_the_longest_mount_point() -> None:
    info = (
        "20 1 0:5 / / rw - ext4 /dev/a rw\n"
        "30 20 0:6 / /dados rw - btrfs /dev/b rw\n"
        "31 30 0:7 / /dados/sub\\040com\\040espaco rw - xfs /dev/c rw\n"
    )
    assert describe_mount(Path("/dados/x"), info) == "btrfs em /dados"
    assert describe_mount(Path("/dadoso"), info) == "ext4 em /"
    assert (
        describe_mount(Path("/dados/sub com espaco/y"), info)
        == "xfs em /dados/sub com espaco"
    )
    assert describe_mount(Path("/x"), "lixo") == "montagem desconhecida"


# --- probe_reflink -------------------------------------------------------------


def test_probe_reflink_refuses_unsupported_and_leaves_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import fcntl

    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()

    def fake_ioctl(fd: int, request: int, arg: int) -> None:
        assert request == paths.FICLONE
        raise OSError(errno.EOPNOTSUPP, "sem suporte")

    monkeypatch.setattr(fcntl, "ioctl", fake_ioctl)
    result = probe_reflink(a, b)
    assert not result.ok and result.errno == errno.EOPNOTSUPP
    assert listing(a, b) == []


def test_probe_reflink_success_leaves_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import fcntl

    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    monkeypatch.setattr(fcntl, "ioctl", lambda fd, request, arg: 0)
    assert probe_reflink(a, b).ok
    assert listing(a, b) == []


def test_probe_reflink_real_filesystem_answers_without_error(tmp_path: Path) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    result = probe_reflink(a, b)  # qualquer das duas respostas vale
    assert isinstance(result.ok, bool)
    assert listing(a, b) == []


# --- probe_source_links --------------------------------------------------------


def test_probe_source_links_real_folders_use_hardlink(folders: Folders) -> None:
    result = probe_source_links(folders, "rtn", "reflink")
    assert (result.deposito, result.visao) == ("hardlink", "ok")
    assert result.errors("reflink") == ()
    assert folders.view("rtn").is_dir() and folders.deposit("rtn").is_dir()
    assert listing(folders.bruto, folders.trabalho) == []


def test_probe_source_links_checks_both_pairs(
    folders: Folders, monkeypatch: pytest.MonkeyPatch
) -> None:
    pairs: list[tuple[Path, Path]] = []
    real = paths.probe_hardlink

    def spy(a: Path, b: Path) -> Any:
        pairs.append((a, b))
        return real(a, b)

    monkeypatch.setattr(paths, "probe_hardlink", spy)
    probe_source_links(folders, "rtn", "recusar")
    assert pairs == [
        (folders.raw("rtn"), folders.deposit("rtn")),
        (folders.deposit("rtn"), folders.view("rtn")),
    ]


def test_probe_source_links_refuses_each_pair_on_its_own(
    folders: Folders, monkeypatch: pytest.MonkeyPatch
) -> None:
    ok = paths.LinkProbe(True)
    no = paths.LinkProbe(False, errno.EXDEV, "recusado por teste")
    reflink_no = paths.LinkProbe(False, errno.EOPNOTSUPP, "sem reflink")

    def run(first: Any, second: Any, clone: Any, recurso: str) -> Any:
        answers = iter([first, second])
        monkeypatch.setattr(paths, "probe_hardlink", lambda a, b: next(answers))
        monkeypatch.setattr(paths, "probe_reflink", lambda a, b: clone)
        return probe_source_links(folders, "rtn", recurso)

    only_view = run(ok, no, reflink_no, "reflink")
    assert (only_view.deposito, only_view.visao) == ("hardlink", "recusado")
    assert only_view.errors("reflink") and only_view.errors(
        "copia"
    )  # visão: sempre erro

    only_deposit = run(no, ok, reflink_no, "reflink")
    assert (only_deposit.deposito, only_deposit.visao) == ("recusado", "ok")
    assert only_deposit.errors("reflink") and only_deposit.errors("recusar")
    assert only_deposit.errors("copia") == ()
    assert only_deposit.notes("copia") and not only_deposit.notes("reflink")


def test_probe_source_links_falls_back_to_reflink_unless_refused(
    folders: Folders, monkeypatch: pytest.MonkeyPatch
) -> None:
    no = paths.LinkProbe(False, errno.EXDEV, "recusado por teste")
    calls: list[str] = []

    def hard(a: Path, b: Path) -> paths.LinkProbe:
        return no if a == folders.raw("rtn") else paths.LinkProbe(True)

    def clone(a: Path, b: Path) -> paths.LinkProbe:
        calls.append("reflink")
        return paths.LinkProbe(True)

    monkeypatch.setattr(paths, "probe_hardlink", hard)
    monkeypatch.setattr(paths, "probe_reflink", clone)
    assert probe_source_links(folders, "rtn", "reflink").deposito == "reflink"
    assert calls == ["reflink"]
    calls.clear()
    assert probe_source_links(folders, "rtn", "recusar").deposito == "recusado"
    assert calls == []


def test_probe_source_links_exdev_simulated_end_to_end(
    folders: Folders, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(os, "link", refuse_link(errno.EXDEV))
    result = probe_source_links(folders, "rtn", "recusar")
    assert (result.deposito, result.visao) == ("recusado", "recusado")
    assert len(result.errors("recusar")) >= 2
    assert listing(folders.bruto, folders.trabalho) == []


# --- sondas deixadas por processo morto ----------------------------------------


def test_sweep_stale_probes_only_removes_old_probes(tmp_path: Path) -> None:
    old = tmp_path / f"{PROBE_PREFIX}1-aa"
    new = tmp_path / f"{PROBE_PREFIX}2-bb"
    other = tmp_path / "dado.parquet"
    for file in (old, new, other):
        file.write_text("x")
    os.utime(old, (1000, 1000))
    removed = sweep_stale_probes(
        [tmp_path, tmp_path / "nao-existe"], max_age=3600, now=1000 + 7200
    )
    # Com ``now`` injetado, só passa de 1 hora o que tem mtime antigo.
    assert removed == [old]
    assert not old.exists() and new.exists() and other.exists()


def test_sweep_stale_probes_keeps_recent_ones(tmp_path: Path) -> None:
    fresh = tmp_path / f"{PROBE_PREFIX}3-cc"
    fresh.write_text("x")
    mtime = fresh.stat().st_mtime
    assert sweep_stale_probes([tmp_path], max_age=3600, now=mtime + 10) == []
    assert fresh.exists()
    assert sweep_stale_probes([tmp_path], max_age=3600, now=mtime + 4000) == [fresh]
