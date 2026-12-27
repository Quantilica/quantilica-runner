"""Filho da conversão, com o ``lake_build`` e o ``lake_audit`` de verdade."""

from __future__ import annotations

import json
import stat
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import pytest

pytest.importorskip("quantilica.analytics")
pytest.importorskip("pyarrow")

from pyarrow import parquet as pq  # noqa: E402

from quantilica.runner import build, build_child  # noqa: E402
from quantilica.runner.build import (  # noqa: E402
    BuildInput,
    BuildSettings,
    BuildStatus,
    run_build,
)
from quantilica.runner.contract_diff import ContractSnapshot  # noqa: E402
from quantilica.runner.paths import Folders  # noqa: E402
from quantilica.runner.proc import Deadline, StepOutcome, run_step  # noqa: E402
from quantilica.runner.view import ViewReport  # noqa: E402

pytestmark = pytest.mark.lake

SOURCE = "fake"
TESTS_DIR = Path(__file__).resolve().parent
CONVERTER_REF = {SOURCE: "support.fake_converter:converter"}


@dataclass
class RealContext:
    """Contexto de teste: executa o filho de verdade, pelo ``run_step`` do runner."""

    folders: Folders
    python: str
    interrupted: threading.Event = field(default_factory=threading.Event)

    def executable(self, name: str) -> str:
        return self.python

    def run_step(
        self,
        argv: Sequence[str],
        *,
        name: str,
        env_extra: Mapping[str, str] | None = None,
        pausable: bool = True,
        graceful: Literal["group", "leader"] = "group",
        grace_seconds: float = 10,
        deadline: Deadline | None = None,
    ) -> StepOutcome:
        return run_step(
            argv, name=name, env_extra=env_extra, pausable=pausable, graceful=graceful,
            grace_seconds=grace_seconds, deadline=deadline,
            interrupted=self.interrupted, poll=0.05,
        )  # fmt: skip


def make_shim(directory: Path, extra_paths: Sequence[Path] = ()) -> str:
    """Interpretador de teste: descarta ``-I -m <módulo>`` e roda o filho com caminhos.

    O filho de produção roda isolado (``-I``), sem enxergar a pasta de testes; o atalho
    mantém o isolamento e só acrescenta ao ``sys.path`` o que o conversor de mentira e o
    ponto de entrada de teste exigem.
    """
    paths = [str(TESTS_DIR), *map(str, extra_paths)]
    code = (
        "import sys; sys.path[:0] = "
        + json.dumps(paths)
        + "; from quantilica.runner.build_child import main; "
        "sys.exit(main(sys.argv[1:]))"
    )
    shim = directory / "python-de-teste"
    shim.write_text(
        f"#!/bin/sh\nshift 3\nexec {sys.executable} -I -c '{code}' \"$@\"\n"
    )
    shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
    return str(shim)


@pytest.fixture
def folders(tmp_path: Path) -> Folders:
    base = tmp_path / "dados"
    return Folders(
        pasta=base,
        bruto=base / "bruto",
        trabalho=base / "trabalho",
        lake=base / "lake",
        ledger=base / "ledger",
        travas=base / "travas",
        estado=base / "estado",
        geracoes=base / "geracoes",
    )


@pytest.fixture
def control(tmp_path: Path) -> Path:
    return tmp_path / "controle"


def configure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, control: Path, **options: Any
) -> None:
    path = tmp_path / "conversor.json"
    path.write_text(
        json.dumps({"source": SOURCE, "control": str(control), **options}),
        encoding="utf-8",
    )
    monkeypatch.setenv("QRUNNER_FAKE_CONVERTER", str(path))


@pytest.fixture
def ctx(folders: Folders, tmp_path: Path) -> Iterator[RealContext]:
    context = RealContext(folders, make_shim(tmp_path))
    yield context
    context.interrupted.set()


def put_view(folders: Folders, names: Sequence[str] = ("a.csv", "b.csv")) -> ViewReport:
    for name in names:
        target = folders.view_root / SOURCE / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(f"conteudo de {name}")
    return ViewReport(
        signature="assinatura", count=len(names), linked=len(names), kept=0,
        removed=0, pending=0, bytes=10,
    )  # fmt: skip


def build_input(report: ViewReport, run_id: str = "r-1", **kwargs: Any) -> BuildInput:
    kwargs.setdefault("converters", CONVERTER_REF)
    kwargs.setdefault("settings", BuildSettings(workers=1, timeout=120.0))
    return BuildInput(
        source=SOURCE,
        build_run_id=run_id,
        run_uid="r",
        force=kwargs.pop("force", False),
        view=report,
        snapshot=ContractSnapshot(2, {"ds1": 1}, 1),
        schema_version=2,
        **kwargs,
    )


def calls(control: Path) -> list[dict[str, Any]]:
    path = control / "calls.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def wait_for(path: Path, seconds: float = 60.0) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.05)
    raise AssertionError(f"o filho não gravou {path}")


# --- build e auditoria de verdade -------------------------------------------------


def test_real_build_and_audit_are_approved(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control, contract_version=2)
    report = put_view(folders)
    result = run_build(ctx, build_input(report))
    assert result.status is BuildStatus.APPROVED, result.audit or result.reason
    assert result.build_done
    assert result.audit_ok
    parquets = sorted((folders.lake / SOURCE / "ds1").glob("*.parquet"))
    assert [p.name for p in parquets] == ["a.parquet", "b.parquet"]
    assert pq.read_table(parquets[0]).num_rows == 2
    summary = json.loads(build.summary_path(folders, SOURCE, "r-1").read_text())
    assert summary["has_errors"] is False
    assert summary["converted"] == 2
    audit = json.loads(build.audit_path(folders, SOURCE, "r-1").read_text())
    assert audit["publicacao"][SOURCE]["resultado"] == "publicado"
    stored = build.load_build_state(folders, SOURCE)
    assert stored is not None
    assert stored.build_id == "r-1"
    assert stored.snapshot.conversor == 2
    assert build.before_path(folders, SOURCE).exists()


def test_force_is_passed_to_the_converter(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control)
    report = put_view(folders)
    assert run_build(ctx, build_input(report)).status is BuildStatus.APPROVED
    assert [c["force"] for c in calls(control)] == [False]
    again = run_build(ctx, build_input(report, "r-2", force=True))
    assert again.status is BuildStatus.APPROVED
    assert [c["force"] for c in calls(control)] == [False, True]


def test_child_skips_the_build_when_the_run_is_already_complete(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control)
    report = put_view(folders)
    assert run_build(ctx, build_input(report)).status is BuildStatus.APPROVED
    assert len(calls(control)) == 1
    # queda entre o fim do run e a gravação dos relatórios: o relatório some
    build.summary_path(folders, SOURCE, "r-1").unlink()
    build.audit_path(folders, SOURCE, "r-1").unlink()
    again = run_build(ctx, build_input(report))
    assert again.status is BuildStatus.APPROVED
    assert len(calls(control)) == 1
    assert not build.summary_path(folders, SOURCE, "r-1").exists()
    assert build.audit_path(folders, SOURCE, "r-1").exists()


def _run_lines(folders: Folders, run_id: str) -> list[dict[str, Any]]:
    path = folders.lake / ".build" / f"{run_id}.jsonl"
    if not path.exists():
        return []
    return [json.loads(x) for x in path.read_text().splitlines() if x]


def test_an_interrupted_rebuild_resumes_the_same_lake_run_with_force(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    """O mesmo ``build_run_id`` com ``force``: as tarefas ok não se refazem."""
    from quantilica.analytics import lake_build as analytics_build

    assert analytics_build.RESUMES_FORCED_RUN is True
    settings = BuildSettings(workers=2, timeout=120.0)
    configure(
        monkeypatch, tmp_path, control,
        datasets=["ds1", "ds2"], behavior_by_dataset={"ds2": "slow"}, seconds=600,
    )  # fmt: skip
    report = put_view(folders)
    results: list[Any] = []
    worker = threading.Thread(
        target=lambda: results.append(
            run_build(ctx, build_input(report, force=True, settings=settings))
        )
    )
    worker.start()
    try:
        wait_for(control / "started")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and not any(
            r.get("dataset") == "ds1" and r.get("status") == "ok"
            for r in _run_lines(folders, "r-1")
        ):
            time.sleep(0.05)
        ctx.interrupted.set()
    finally:
        worker.join(120)
    (first,) = results
    assert first.status is BuildStatus.INTERRUPTED
    assert not build_child.run_is_complete(folders.lake, "r-1")
    assert _run_lines(folders, "r-1")[0]["force"] is True

    ctx.interrupted.clear()
    configure(monkeypatch, tmp_path, control, datasets=["ds1", "ds2"])
    second = run_build(ctx, build_input(report, force=True, settings=settings))

    assert second.status is BuildStatus.APPROVED, second.audit or second.reason
    summary = json.loads(build.summary_path(folders, SOURCE, "r-1").read_text())
    assert summary["resumed_run"] is True and summary["force"] is True
    assert summary["sources"][SOURCE]["tasks_already_done"] == 1
    made = calls(control)
    assert [c["dataset"] for c in made].count("ds1") == 1
    assert [c["dataset"] for c in made].count("ds2") == 2
    assert all(c["force"] for c in made)
    assert len(list((folders.lake / ".build").glob("*.jsonl"))) == 1


def test_converter_errors_exit_one_with_a_report_and_no_audit(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control, behavior="errors")
    result = run_build(ctx, build_input(put_view(folders)))
    assert result.status is BuildStatus.FAILED
    assert result.exit_code == 1
    assert result.build_done
    assert result.summary is not None and result.summary["has_errors"] is True
    assert result.audit is None
    assert not folders.build_state(SOURCE).exists()
    # repetir o mesmo run sem refazer a conversão continua falhando
    again = run_build(ctx, build_input(put_view(folders)))
    assert again.status is BuildStatus.FAILED
    assert len(calls(control)) == 1


def test_unknown_source_is_a_build_error(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control)
    report = put_view(folders)
    result = run_build(ctx, build_input(report, converters={}))
    assert result.status is BuildStatus.FAILED
    assert not build.summary_path(folders, SOURCE, "r-1").exists()


def test_audit_with_a_missing_parquet_is_rejected(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control)
    report = put_view(folders)
    assert run_build(ctx, build_input(report)).status is BuildStatus.APPROVED
    folders.build_state(SOURCE).unlink()
    (folders.lake / SOURCE / "ds1" / "a.parquet").unlink()
    build.summary_path(folders, SOURCE, "r-1").unlink()
    build.audit_path(folders, SOURCE, "r-1").unlink()
    result = run_build(ctx, build_input(report))
    assert result.status is BuildStatus.REJECTED
    assert result.audit is not None and result.audit["ok"] is False
    assert not folders.build_state(SOURCE).exists()


def test_known_exceptions_reach_the_audit(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control, skip=["b.csv"])
    report = put_view(folders)
    refused = run_build(ctx, build_input(report))
    assert refused.status is BuildStatus.REJECTED
    assert refused.audit is not None
    assert "sem_parquet" in {f["category"] for f in refused.audit["findings"]}
    result = run_build(
        ctx, build_input(report, "r-2", known_exceptions=[f"{SOURCE}/b.csv"])
    )
    assert result.status is BuildStatus.APPROVED, result.audit


# --- sinais e prazo ---------------------------------------------------------------


def test_sigterm_during_the_build_exits_143_and_leaves_the_run_open(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control, behavior="slow", seconds=600)
    report = put_view(folders)
    started = control / "started"
    results: list[Any] = []
    worker = threading.Thread(
        target=lambda: results.append(run_build(ctx, build_input(report)))
    )
    worker.start()
    try:
        wait_for(started)
        ctx.interrupted.set()
    finally:
        worker.join(120)
    assert not worker.is_alive()
    (result,) = results
    assert result.status is BuildStatus.INTERRUPTED
    assert result.exit_code == 143
    assert not result.build_done
    assert not build.summary_path(folders, SOURCE, "r-1").exists()
    assert not folders.build_state(SOURCE).exists()
    assert not build_child.run_is_complete(folders.lake, "r-1")


def test_build_timeout_exits_124(
    ctx: RealContext, folders: Folders, tmp_path: Path, control: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # fmt: skip
    configure(monkeypatch, tmp_path, control, behavior="slow", seconds=600)
    settings = BuildSettings(workers=1, timeout=3.0)
    result = run_build(ctx, build_input(put_view(folders), settings=settings))
    assert result.status is BuildStatus.TIMEOUT
    assert result.exit_code == 124
    assert not folders.build_state(SOURCE).exists()


# --- conversor achado pelo ponto de entrada ---------------------------------------


def test_converter_is_found_through_the_entry_point(
    folders: Folders, tmp_path: Path, control: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = tmp_path / "site"
    info = site / "conversor_de_mentira-0.0.1.dist-info"
    info.mkdir(parents=True)
    (info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: conversor-de-mentira\nVersion: 0.0.1\n"
    )
    (info / "entry_points.txt").write_text(
        f"[quantilica.lake]\n{SOURCE} = support.fake_converter:converter\n"
    )
    configure(monkeypatch, tmp_path, control)
    context = RealContext(folders, make_shim(tmp_path, [site]))
    report = put_view(folders)
    result = run_build(context, build_input(report, converters=None))
    assert result.status is BuildStatus.APPROVED, result.reason
    assert len(calls(control)) == 1


# --- função do filho, sem processo ------------------------------------------------


def write_spec(tmp_path: Path, **override: Any) -> Path:
    spec = {
        "versao": 1, "fonte": SOURCE, "view_root": str(tmp_path / "v"),
        "lake_root": str(tmp_path / "l"), "scratch": str(tmp_path / "s"),
        "build_run_id": "r-1", "force": False, "workers": 1, "memory": None,
        "threads": None, "profile": None, "check_disk": True,
        "prevent_sleep": False, "known_exceptions": "",
    }  # fmt: skip
    spec.update(override)
    path = tmp_path / "rodada" / "spec-r-1.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(spec))
    return path


def test_insufficient_disk_exits_75(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise build_child.InsufficientDiskError("sem espaço")

    monkeypatch.setattr(build_child, "lake_build", refuse)
    assert build_child.main(["--spec", str(write_spec(tmp_path))]) == 75


def test_keyboard_interrupt_exits_143(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupt(*args: Any, **kwargs: Any) -> Any:
        raise KeyboardInterrupt("sinal")

    monkeypatch.setattr(build_child, "lake_build", interrupt)
    assert build_child.main(["--spec", str(write_spec(tmp_path))]) == 143


def test_lake_build_error_exits_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*args: Any, **kwargs: Any) -> Any:
        raise build_child.LakeBuildError("sem conversor")

    monkeypatch.setattr(build_child, "lake_build", fail)
    assert build_child.main(["--spec", str(write_spec(tmp_path))]) == 1


def test_invalid_spec_exits_78(tmp_path: Path) -> None:
    assert build_child.main(["--spec", str(tmp_path / "nao-existe.json")]) == 78
    path = write_spec(tmp_path, ninguem="x")
    assert build_child.main(["--spec", str(path)]) == 78


def test_run_is_complete_reads_the_last_line(tmp_path: Path) -> None:
    runs = tmp_path / ".build"
    runs.mkdir()
    done = {"event": "run_complete", "run_id": "r"}
    (runs / "r.jsonl").write_text(
        json.dumps({"dataset": "x"}) + "\n" + json.dumps(done)
    )
    assert build_child.run_is_complete(tmp_path, "r")
    (runs / "p.jsonl").write_text(
        json.dumps(done) + "\n" + json.dumps({"dataset": "x"})
    )
    assert not build_child.run_is_complete(tmp_path, "p")
    (runs / "t.jsonl").write_text(json.dumps(done) + "\n{truncada")
    assert not build_child.run_is_complete(tmp_path, "t")
    assert not build_child.run_is_complete(tmp_path, "ausente")


_: Callable[..., Any] | None = None
