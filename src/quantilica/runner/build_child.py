"""Processo filho da conversão: ``lake_build`` seguido de ``lake_audit``.

Roda dentro da geração, como ``python -I -m quantilica.runner.build_child --spec
<arquivo>``, para que a conversão tenha grupo, prazo, sinal e medição de recursos
próprios e o tratador de sinais do analytics não colida com o da rodada. É o único
módulo do runner que importa o analytics.

Saídas: 0 conversão e auditoria concluídas; 1 erro de conversão ou da auditoria; 75
espaço em disco insuficiente; 78 especificação inválida; 143 interrompido por
SIGTERM, SIGHUP ou SIGINT.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib
import json
import os
import secrets
import signal
import sys
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from quantilica.analytics.lake_audit import lake_audit
from quantilica.analytics.lake_build import (
    BUILD_DIRNAME,
    EVENT_RUN_COMPLETE,
    BuildSummary,
    InsufficientDiskError,
    LakeBuildError,
    lake_build,
)

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_DISK = 75
EXIT_SPEC = 78
EXIT_INTERRUPTED = 143

SPEC_FIELDS = {
    "versao", "fonte", "view_root", "lake_root", "scratch", "build_run_id", "force",
    "workers", "memory", "threads", "profile", "check_disk", "prevent_sleep",
    "known_exceptions", "converters",
}  # fmt: skip


class SpecError(ValueError):
    """Especificação ilegível ou incompleta."""


def _write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    try:
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def read_spec(path: Path) -> dict[str, Any]:
    """Lê e valida a especificação gravada pelo pai."""
    try:
        spec = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise SpecError(f"não consegui ler a especificação {path}: {exc}") from exc
    if not isinstance(spec, dict) or spec.get("versao") != 1:
        raise SpecError("especificação com versão desconhecida")
    unknown = set(spec) - SPEC_FIELDS
    if unknown:
        raise SpecError(f"especificação com campo desconhecido: {sorted(unknown)}")
    for key in ("fonte", "view_root", "lake_root", "scratch", "build_run_id"):
        if not isinstance(spec.get(key), str) or not spec[key]:
            raise SpecError(f"especificação sem {key}")
    return spec


def run_is_complete(lake_root: Path, run_id: str) -> bool:
    """Verdadeiro quando a última linha do run é o fechamento (``run_complete``)."""
    path = lake_root / BUILD_DIRNAME / f"{run_id}.jsonl"
    try:
        lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line]
    except OSError:
        return False
    if not lines:
        return False
    try:
        last = json.loads(lines[-1])
    except ValueError:
        return False
    return isinstance(last, dict) and last.get("event") == EVENT_RUN_COMPLETE


def _resolve(ref: str) -> Any:
    module, _, attr = ref.partition(":")
    return getattr(importlib.import_module(module), attr)


def _converters(spec: Mapping[str, Any]) -> dict[str, Any] | None:
    refs = spec.get("converters")
    if not refs:
        return None
    return {source: _resolve(ref) for source, ref in refs.items()}


def _known_exceptions(spec: Mapping[str, Any]) -> list[str]:
    path = spec.get("known_exceptions")
    if not path:
        return []
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise SpecError(f"não consegui ler as exceções conhecidas: {exc}") from exc
    return [line for line in text.splitlines() if line.strip()]


def summary_report(summary: BuildSummary) -> dict[str, Any]:
    """O resumo do ``lake_build`` que fica gravado: totais e o que falhou."""
    data = summary.to_dict()
    data["converted"] = summary.converted
    data["skipped"] = summary.skipped
    data["errors"] = summary.errors
    return data


@contextlib.contextmanager
def _interrupts_as_keyboard_interrupt() -> Iterator[None]:
    """SIGTERM e SIGHUP viram ``KeyboardInterrupt`` também fora do ``lake_build``."""

    def handler(signum: int, frame: Any) -> None:
        raise KeyboardInterrupt(f"interrompido pelo sinal {signum}")

    previous = {
        sig: signal.signal(sig, handler) for sig in (signal.SIGTERM, signal.SIGHUP)
    }
    try:
        yield
    finally:
        for sig, old in previous.items():
            signal.signal(sig, old)


def _convert(spec: Mapping[str, Any], report_dir: Path) -> int | None:
    """Passos 1 e 2: devolve um código de saída para parar, ou ``None`` para seguir."""
    run_id, source = spec["build_run_id"], spec["fonte"]
    lake_root = Path(spec["lake_root"])
    summary_file = report_dir / f"{run_id}.json"
    if run_is_complete(lake_root, run_id):
        try:
            previous = json.loads(summary_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if isinstance(previous, dict) and previous.get("has_errors"):
            print(f"o run {run_id} já terminou com erros de conversão", file=sys.stderr)
            return EXIT_FAILED
        return None
    try:
        summary = lake_build(
            spec["view_root"],
            lake_root,
            sources=[source],
            scratch=spec["scratch"],
            workers=spec.get("workers"),
            memory=spec.get("memory"),
            threads=spec.get("threads"),
            profile=spec.get("profile"),
            force=bool(spec.get("force")),
            retry_errors=False,
            check_disk=bool(spec.get("check_disk", True)),
            prevent_sleep=bool(spec.get("prevent_sleep")),
            converters=_converters(spec),
            run_id=run_id,
        )
    except InsufficientDiskError as exc:
        print(f"espaço em disco insuficiente: {exc}", file=sys.stderr)
        return EXIT_DISK
    except LakeBuildError as exc:
        print(f"a conversão não pôde começar: {exc}", file=sys.stderr)
        return EXIT_FAILED
    _write_json(summary_file, summary_report(summary))
    if summary.has_errors:
        print(summary.format(), file=sys.stderr)
        return EXIT_FAILED
    return None


def _audit(spec: Mapping[str, Any], report_dir: Path) -> int:
    """Passo 3: auditoria sem leitores nem integridade, com o marcador limpo."""
    run_id, source = spec["build_run_id"], spec["fonte"]
    report = lake_audit(
        spec["lake_root"],
        input_dir=spec["view_root"],
        sources=[source],
        readers=False,
        integrity=False,
        clear_marker=True,
        known_exceptions=_known_exceptions(spec),
        workers=spec.get("workers"),
        converters=_converters(spec),
    )
    _write_json(report_dir / f"{run_id}.auditoria.json", report.to_dict())
    return EXIT_OK


def run(spec_file: Path) -> int:
    spec = read_spec(spec_file)
    report_dir = spec_file.parent
    stop = _convert(spec, report_dir)
    if stop is not None:
        return stop
    return _audit(spec, report_dir)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="build_child", description=__doc__)
    parser.add_argument("--spec", required=True, type=Path)
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        with _interrupts_as_keyboard_interrupt():
            return run(args.spec)
    except SpecError as exc:
        print(str(exc), file=sys.stderr)
        return EXIT_SPEC
    except KeyboardInterrupt:
        return EXIT_INTERRUPTED
    except InsufficientDiskError as exc:
        print(f"espaço em disco insuficiente: {exc}", file=sys.stderr)
        return EXIT_DISK
    except LakeBuildError as exc:
        print(str(exc), file=sys.stderr)
        return EXIT_FAILED


if __name__ == "__main__":
    sys.exit(main())
