"""Decisão de converter, estado do build e leitura dos relatórios do filho."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import pytest
from quantilica.core.ledger import pairs_signature

from quantilica.runner import build
from quantilica.runner.build import (
    BuildInput,
    BuildSettings,
    BuildState,
    BuildStatus,
    Flags,
    RebuildRequest,
    approved,
    decide,
    run_build,
)
from quantilica.runner.contract_diff import ContractSnapshot
from quantilica.runner.paths import Folders
from quantilica.runner.proc import Deadline, StepOutcome
from quantilica.runner.view import ViewReport

SOURCE = "fonte"
NOW = build._now


def snap(
    conversor: int | None = 2, datasets: dict[str, int] | None = None, layout: int = 1
) -> ContractSnapshot:
    return ContractSnapshot(conversor, datasets or {"ds1": 1}, layout)


def view(pairs: list[tuple[str, str]] | None = None, pending: int = 0) -> ViewReport:
    pairs = pairs if pairs is not None else [("a", "1")]
    return ViewReport(
        signature=pairs_signature(pairs),
        count=len(pairs),
        linked=len(pairs),
        kept=0,
        removed=0,
        pending=pending,
        bytes=10 * len(pairs),
    )


def state_for(report: ViewReport, snapshot: ContractSnapshot, pendentes: int = 0):
    return BuildState(
        assinatura=report.signature, pendentes=pendentes, snapshot=snapshot
    )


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


# --- decide: a tabela de decisões ---------------------------------------------


def test_rebuild_flag_forces_without_confirmation() -> None:
    report = view()
    decision = decide(state_for(report, snap()), report, snap(), 1, Flags(rebuild=True))
    assert decision.kind == "rebuild"
    assert decision.force
    assert decision.origin == "pedido"


def test_no_state_is_an_incremental_build() -> None:
    assert decide(None, view(), snap(), 1, Flags()).kind == "incremental"


def test_nothing_changed_is_unchanged() -> None:
    report = view()
    decision = decide(state_for(report, snap()), report, snap(), 1, Flags())
    assert decision.kind == "unchanged"
    assert decision.reason == "sem_mudanca"
    assert not decision.converts


def test_different_view_signature_is_incremental() -> None:
    old, new = view([("a", "1")]), view([("a", "1"), ("b", "2")])
    decision = decide(state_for(old, snap()), new, snap(), 1, Flags())
    assert decision.kind == "incremental"


def test_pending_items_never_give_unchanged() -> None:
    report = view(pending=1)
    decision = decide(
        state_for(report, snap(), pendentes=1), report, snap(), 1, Flags()
    )
    assert decision.kind == "incremental"


def test_pending_item_verified_later_triggers_build() -> None:
    # Primeira rodada: a versão de b ainda não foi verificada e fica de fora.
    first = view([("a", "1")], pending=1)
    assert decide(None, first, snap(), 1, Flags()).kind == "incremental"
    recorded = state_for(first, snap(), pendentes=first.pending)
    # Rodada seguinte: nada mudou, mas ainda há pendente. Continua convertendo.
    assert decide(recorded, first, snap(), 1, Flags()).kind == "incremental"
    # Depois da verificação a visão liga b e a assinatura efetiva difere.
    verified = view([("a", "1"), ("b", "2")])
    assert verified.signature != first.signature
    assert decide(recorded, verified, snap(), 1, Flags()).kind == "incremental"
    # Com o build aprovado e nenhum pendente, a rodada seguinte pula.
    done = state_for(verified, snap(), pendentes=0)
    assert decide(done, verified, snap(), 1, Flags()).kind == "unchanged"


def test_state_with_pending_and_same_signature_is_not_unchanged() -> None:
    report = view()
    decision = decide(
        state_for(report, snap(), pendentes=2), report, snap(), 1, Flags()
    )
    assert decision.kind == "incremental"


def test_converter_contract_change_needs_confirmation() -> None:
    report = view()
    decision = decide(state_for(report, snap(2)), report, snap(3), 1, Flags())
    assert decision.kind == "rebuild_pending"
    assert decision.origin == "contrato"


def test_dataset_only_contract_change_is_not_unchanged() -> None:
    report = view()
    old = snap(None, {"ds1": 2})
    new = snap(None, {"ds1": 3})
    decision = decide(state_for(report, old), report, new, 1, Flags())
    assert decision.kind == "rebuild_pending"


def test_layout_change_needs_confirmation() -> None:
    report = view()
    decision = decide(state_for(report, snap()), report, snap(), 2, Flags())
    assert decision.kind == "rebuild_pending"
    assert "layout" in decision.reason


def test_confirm_flag_turns_pending_into_rebuild() -> None:
    report = view()
    decision = decide(
        state_for(report, snap(2)), report, snap(3), 1, Flags(confirm=True)
    )
    assert decision.kind == "rebuild"
    assert decision.origin == "autorizada"


def _request(
    antes: ContractSnapshot, depois: ContractSnapshot, *, authorized: bool
) -> RebuildRequest:
    return RebuildRequest(
        "2026-01-01T00:00:00Z", "contrato", antes.contratos(), depois.contratos(),
        authorized,
    )  # fmt: skip


def test_stored_authorization_applies_only_to_its_pair() -> None:
    report = view()
    state = state_for(report, snap(2))
    ok = Flags(request=_request(snap(2), snap(3), authorized=True))
    assert decide(state, report, snap(3), 1, ok).kind == "rebuild"
    # o contrato mudou de novo: a autorização do par antigo não vale
    assert decide(state, report, snap(4), 1, ok).kind == "rebuild_pending"
    not_yet = Flags(request=_request(snap(2), snap(3), authorized=False))
    assert decide(state, report, snap(3), 1, not_yet).kind == "rebuild_pending"


def test_first_declaration_is_incremental_and_never_rebuilds() -> None:
    report = view()
    state = state_for(report, snap(None, {"ds1": 1}))
    decision = decide(state, report, snap(2, {"ds1": 1}), 1, Flags())
    assert decision.kind == "incremental"
    assert "passou a declarar" in decision.reason


def test_dropped_declaration_uses_dataset_map_with_a_warning() -> None:
    report = view()
    state = state_for(report, snap(2, {"ds1": 1}))
    same_map = decide(state, report, snap(None, {"ds1": 1}), 1, Flags())
    assert same_map.kind == "unchanged"
    assert same_map.warnings
    changed = decide(state, report, snap(None, {"ds1": 2}), 1, Flags())
    assert changed.kind == "rebuild_pending"


# --- pedido de reconstrução -------------------------------------------------------


def test_rebuild_request_is_written_authorized_for_the_flag(folders: Folders) -> None:
    report = view()
    state = state_for(report, snap())
    decision = decide(state, report, snap(), 1, Flags(rebuild=True))
    build.store_request(folders, SOURCE, decision, state, snap())
    request = build.load_rebuild_request(folders, SOURCE)
    assert request is not None
    assert request.origem == "pedido"
    assert request.autorizada


def test_pending_request_is_written_unauthorized(folders: Folders) -> None:
    report = view()
    state = state_for(report, snap(2))
    decision = decide(state, report, snap(3), 1, Flags())
    build.store_request(folders, SOURCE, decision, state, snap(3))
    request = build.load_rebuild_request(folders, SOURCE)
    assert request is not None
    assert not request.autorizada
    assert request.contrato_antes == snap(2).contratos()
    assert request.contrato_depois == snap(3).contratos()


def test_a_pending_decision_does_not_erase_an_authorization(folders: Folders) -> None:
    antes, depois = snap(2), snap(3)
    build.write_rebuild_request(
        folders, SOURCE, _request(antes, depois, authorized=True)
    )
    report = view()
    state = state_for(report, antes)
    decision = decide(state, report, depois, 1, Flags())
    build.store_request(folders, SOURCE, decision, state, depois)
    request = build.load_rebuild_request(folders, SOURCE)
    assert request is not None
    assert request.autorizada


def test_confirmed_rebuild_survives_an_interruption(folders: Folders) -> None:
    antes, depois = snap(2), snap(3)
    report = view()
    state = state_for(report, antes)
    first = decide(state, report, depois, 1, Flags())
    build.store_request(folders, SOURCE, first, state, depois)
    assert first.kind == "rebuild_pending"
    confirmed = decide(state, report, depois, 1, Flags(confirm=True))
    assert confirmed.kind == "rebuild"
    build.store_request(folders, SOURCE, confirmed, state, depois)
    # a rodada seguinte já não traz a opção
    request = build.load_rebuild_request(folders, SOURCE)
    assert request is not None
    assert request.autorizada
    again = decide(state, report, depois, 1, Flags(request=request))
    assert again.kind == "rebuild"


# --- aprovação estrita ------------------------------------------------------------


def audit_report(
    *, ok: bool = True, result: str = "publicado", categories: Sequence[str] = ()
) -> dict[str, Any]:
    return {
        "ok": ok,
        "publicacao": {SOURCE: {"build_id": "b1", "resultado": result}},
        "findings": [{"category": c} for c in categories],
    }


@pytest.mark.parametrize(
    ("report", "expected"),
    [
        (audit_report(), True),
        (audit_report(ok=False), False),
        (audit_report(result="incompleto"), False),
        (audit_report(result="em_atualizacao"), False),
        (audit_report(categories=["manifesto_divergente"]), False),
        (audit_report(categories=["parquet_fora_do_manifesto"]), False),
        (audit_report(categories=["sem_parquet_informativo"]), True),
        ({"ok": True, "publicacao": {}, "findings": []}, False),
        ({"ok": True, "findings": []}, False),
    ],
)
def test_strict_approval(report: dict[str, Any], expected: bool) -> None:
    assert approved(report, SOURCE) is expected


# --- run_build com um filho de mentira --------------------------------------------


@dataclass
class ScriptedContext:
    """Contexto cujo passo faz o que o teste manda, no lugar do processo filho."""

    folders: Folders
    behave: Callable[[Path, StepOutcome], StepOutcome]
    calls: list[dict[str, Any]] = field(default_factory=list)

    def executable(self, name: str) -> str:
        return f"/geracao/venv/bin/{name}"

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
        self.calls.append(
            {
                "argv": list(argv),
                "name": name,
                "env_extra": dict(env_extra or {}),
                "pausable": pausable,
                "graceful": graceful,
                "grace_seconds": grace_seconds,
                "deadline": deadline,
            }
        )
        spec = Path(argv[argv.index("--spec") + 1])
        return self.behave(spec, outcome(0))


def outcome(code: int, **extra: Any) -> StepOutcome:
    return StepOutcome(
        name="conversao", exit_code=code, signal=extra.pop("signal", None),
        seconds=1.0, peak_memory_mb=1.0, log_path=None, **extra,
    )  # fmt: skip


def write_reports(spec: Path, *, summary: bool = True, audit: dict | None = None):
    run_id = json.loads(spec.read_text())["build_run_id"]
    if summary:
        (spec.parent / f"{run_id}.json").write_text('{"has_errors": false}')
    if audit is not None:
        (spec.parent / f"{run_id}.auditoria.json").write_text(json.dumps(audit))


def request_for_build(*, force: bool = False, **kwargs: Any) -> BuildInput:
    return BuildInput(
        source=SOURCE,
        build_run_id="run1-1",
        run_uid="run1",
        force=force,
        view=view(),
        snapshot=snap(3),
        schema_version=2,
        converter={"distribuicao": "pacote", "versao": "1.0"},
        **kwargs,
    )


def test_run_build_runs_the_child_the_way_the_design_asks(folders: Folders) -> None:
    ctx = ScriptedContext(
        folders, lambda spec, out: (write_reports(spec, audit=audit_report()), out)[1]
    )
    settings = BuildSettings(
        workers=3, memory=12_000_000_000, threads=2, profile="batch",
        prevent_sleep=True, timeout=7200.0,
    )  # fmt: skip
    result = run_build(
        ctx,
        request_for_build(
            settings=settings,
            known_exceptions=["fonte/a.csv"],
            converters={SOURCE: "pacote.modulo:atributo"},
        ),
    )
    assert result.status is BuildStatus.APPROVED
    (call,) = ctx.calls
    assert call["name"] == "conversao"
    assert call["graceful"] == "leader"
    assert call["grace_seconds"] == 120
    assert call["pausable"] is False
    assert call["deadline"].total == 7200.0
    scratch = str(folders.scratch(SOURCE))
    assert call["env_extra"] == {"TMPDIR": scratch, "TEMP": scratch, "TMP": scratch}
    assert call["argv"][:4] == [
        "/geracao/venv/bin/python", "-I", "-m", "quantilica.runner.build_child",
    ]  # fmt: skip
    spec = json.loads(Path(call["argv"][-1]).read_text())
    assert spec["fonte"] == SOURCE
    assert spec["view_root"] == str(folders.view_root)
    assert spec["lake_root"] == str(folders.lake)
    assert spec["scratch"] == scratch
    assert spec["build_run_id"] == "run1-1"
    assert spec["force"] is False
    assert (spec["workers"], spec["memory"], spec["threads"]) == (3, "12GB", 2)
    assert spec["profile"] == "batch"
    assert spec["prevent_sleep"] is True
    assert spec["converters"] == {SOURCE: "pacote.modulo:atributo"}
    assert Path(spec["known_exceptions"]).read_text() == "fonte/a.csv\n"


def test_no_exceptions_gives_an_empty_path_and_no_converters_key(
    folders: Folders,
) -> None:
    ctx = ScriptedContext(folders, lambda spec, out: out)
    run_build(ctx, request_for_build())
    spec = json.loads(Path(ctx.calls[0]["argv"][-1]).read_text())
    assert spec["known_exceptions"] == ""
    assert "converters" not in spec


def test_state_is_written_only_after_approval(folders: Folders) -> None:
    seen: list[bool] = []

    def behave(spec: Path, out: StepOutcome) -> StepOutcome:
        seen.append(folders.build_state(SOURCE).exists())
        write_reports(spec, audit=audit_report())
        return out

    result = run_build(ScriptedContext(folders, behave), request_for_build())
    assert seen == [False]
    assert result.state is not None
    recorded = build.load_build_state(folders, SOURCE)
    assert recorded == result.state
    assert recorded is not None
    assert recorded.assinatura == view().signature
    assert recorded.snapshot == snap(3)
    assert recorded.build_id == "b1"
    assert recorded.build_run_id == "run1-1"
    assert recorded.run_uid == "run1"
    assert recorded.arquivos == 1
    assert recorded.auditoria == {"resultado": "publicado", "achados": 0}
    stored = json.loads(folders.build_state(SOURCE).read_text())
    assert stored["contract_version"] == 3
    assert stored["layout_version"] == 1
    assert stored["contratos"] == {"conversor": 3, "datasets": {"ds1": 1}}


def test_rejected_audit_does_not_write_the_state(folders: Folders) -> None:
    ctx = ScriptedContext(
        folders,
        lambda spec, out: (
            write_reports(
                spec, audit=audit_report(categories=["manifesto_divergente"])
            ),
            out,
        )[1],
    )
    result = run_build(ctx, request_for_build())
    assert result.status is BuildStatus.REJECTED
    assert result.exit_code == 1
    assert result.build_done
    assert not folders.build_state(SOURCE).exists()


def test_missing_audit_report_fails_without_state(folders: Folders) -> None:
    ctx = ScriptedContext(folders, lambda spec, out: (write_reports(spec), out)[1])
    result = run_build(ctx, request_for_build())
    assert result.status is BuildStatus.FAILED
    assert result.build_done
    assert not folders.build_state(SOURCE).exists()


@pytest.mark.parametrize(
    ("raw", "status", "code"),
    [
        (dict(code=1), BuildStatus.FAILED, 1),
        (dict(code=75), BuildStatus.DISK, 75),
        (dict(code=143), BuildStatus.INTERRUPTED, 143),
        (dict(code=130), BuildStatus.INTERRUPTED, 130),
        (dict(code=143, interrupted=True), BuildStatus.INTERRUPTED, 143),
        (dict(code=143, signal=15), BuildStatus.INTERRUPTED, 143),
        (dict(code=124), BuildStatus.TIMEOUT, 124),
        (dict(code=143, timed_out=True), BuildStatus.TIMEOUT, 124),
        (dict(code=3), BuildStatus.FAILED, 1),
    ],
)
def test_child_exits_are_mapped(
    folders: Folders, raw: dict[str, Any], status: BuildStatus, code: int
) -> None:
    raw = dict(raw)
    exit_code = raw.pop("code")
    ctx = ScriptedContext(folders, lambda spec, out: outcome(exit_code, **raw))
    result = run_build(ctx, request_for_build())
    assert result.status is status
    assert result.exit_code == code
    assert not folders.build_state(SOURCE).exists()


def test_exit_one_with_a_summary_marks_the_build_as_done(folders: Folders) -> None:
    def behave(spec: Path, out: StepOutcome) -> StepOutcome:
        write_reports(spec)
        return outcome(1)

    result = run_build(ScriptedContext(folders, behave), request_for_build())
    assert result.status is BuildStatus.FAILED
    assert result.build_done
    assert not result.audit_ok


def test_interrupted_child_without_reports_is_not_done(folders: Folders) -> None:
    result = run_build(
        ScriptedContext(folders, lambda spec, out: outcome(143)), request_for_build()
    )
    assert not result.build_done
    assert result.summary is None


def test_before_snapshot_is_written_once_and_before_the_child(folders: Folders) -> None:
    parquet = folders.lake_of(SOURCE) / "ds1" / "a.parquet"
    parquet.parent.mkdir(parents=True)
    parquet.write_bytes(b"12345")
    seen: list[bool] = []

    def behave(spec: Path, out: StepOutcome) -> StepOutcome:
        seen.append(build.before_path(folders, SOURCE).exists())
        (parquet.parent / "b.parquet").write_bytes(b"x")
        return outcome(143)

    run_build(ScriptedContext(folders, behave), request_for_build())
    assert seen == [True]
    items = json.loads(build.before_path(folders, SOURCE).read_text())
    assert [(i["caminho"], i["tamanho"]) for i in items] == [("ds1/a.parquet", 5)]
    assert items[0]["mtime_ns"] == parquet.stat().st_mtime_ns
    # a retomada mantém o retrato original, de antes do primeiro passo
    run_build(
        ScriptedContext(folders, lambda spec, out: outcome(143)), request_for_build()
    )
    again = json.loads(build.before_path(folders, SOURCE).read_text())
    assert [i["caminho"] for i in again] == ["ds1/a.parquet"]
    build.clear_before(folders, SOURCE)
    assert not build.before_path(folders, SOURCE).exists()
    build.clear_before(folders, SOURCE)


def test_rebuild_request_is_removed_only_after_approval(folders: Folders) -> None:
    pair = _request(snap(2), snap(3), authorized=True)
    build.write_rebuild_request(folders, SOURCE, pair)
    failed = ScriptedContext(folders, lambda spec, out: outcome(124, timed_out=True))
    run_build(failed, request_for_build(force=True))
    assert folders.rebuild_request(SOURCE).exists()
    rejected = ScriptedContext(
        folders,
        lambda spec, out: (write_reports(spec, audit=audit_report(ok=False)), out)[1],
    )
    run_build(rejected, request_for_build(force=True))
    assert folders.rebuild_request(SOURCE).exists()
    approved_ctx = ScriptedContext(
        folders, lambda spec, out: (write_reports(spec, audit=audit_report()), out)[1]
    )
    run_build(approved_ctx, request_for_build(force=True))
    assert not folders.rebuild_request(SOURCE).exists()


def test_incremental_approval_keeps_a_pending_request(folders: Folders) -> None:
    build.write_rebuild_request(
        folders, SOURCE, _request(snap(2), snap(3), authorized=False)
    )
    ctx = ScriptedContext(
        folders, lambda spec, out: (write_reports(spec, audit=audit_report()), out)[1]
    )
    run_build(ctx, request_for_build(force=False))
    assert folders.rebuild_request(SOURCE).exists()


def test_record_unchanged_updates_only_signature_pending_and_check_time(
    folders: Folders,
) -> None:
    old = view([("a", "1")])
    state = BuildState(
        assinatura=old.signature, pendentes=0, snapshot=snap(3), build_id="b1",
        arquivos=1,
    )  # fmt: skip
    build.write_json_atomic(folders.build_state(SOURCE), state.to_json())
    new = view([("a", "1")], pending=0)
    updated = build.record_unchanged(folders, SOURCE, state, new)
    assert updated.verificado_em is not None
    stored = build.load_build_state(folders, SOURCE)
    assert stored == updated
    assert stored is not None
    assert stored.build_id == "b1"
    assert stored.snapshot == snap(3)


def test_state_with_unknown_version_is_refused(folders: Folders) -> None:
    folders.build_state(SOURCE).parent.mkdir(parents=True)
    folders.build_state(SOURCE).write_text('{"versao": 9}')
    with pytest.raises(build.BuildStateError):
        build.load_build_state(folders, SOURCE)
