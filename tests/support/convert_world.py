"""Mundo de mentira para a etapa de conversão: ledger com concessões e o filho real.

``ConvertLedger`` responde ao que a conversão pede do ledger (vigentes, exceções,
execuções e concessões). ``make_convert_world`` monta a rodada sobre ``round_world``
com a etapa de conversão de verdade e, no lugar do Python da geração, um atalho que
roda o filho do build com o conversor de mentira de ``fake_converter``.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from quantilica.runner.ledgerapi import (
    CurrentListing,
    CurrentVersion,
    Lease,
    LeaseHeld,
    OpenedRun,
)
from support.round_world import GENERATION_ID, HOST_ID, World, make_world

TESTS_DIR = Path(__file__).resolve().parent.parent
SOURCE = "rtn"
CONVERTER_REF = {SOURCE: "support.fake_converter:converter"}
CONFIG_ENV = "QRUNNER_FAKE_CONVERTER"


class ConvertLedger:
    """O que a conversão usa do ledger, com as concessões na memória."""

    holder = HOST_ID

    def __init__(self) -> None:
        self.items: list[CurrentVersion] = []
        self.opened: list[str] = []
        self.closed_runs: list[tuple[str, str]] = []
        self.leases: dict[str, str] = {}
        self.acquired: list[str] = []
        self.released: list[str] = []
        self.renewed: list[str] = []
        self.exception_paths: tuple[str, ...] = ()
        self.closed = False

    def current(self, source: str) -> CurrentListing:
        return CurrentListing(source, "assinatura", tuple(self.items))

    def exceptions(self, source: str | None = None) -> tuple[str, ...]:
        return self.exception_paths

    def open_run(self, run_uid: str, **_: Any) -> OpenedRun:
        self.opened.append(str(run_uid))
        return OpenedRun(str(run_uid), True)

    def close_run(self, run_uid: str, *, status: str, **_: Any) -> None:
        self.closed_runs.append((str(run_uid), status))

    def _lease(self, name: str, holder: str) -> Lease:
        return Lease(name, holder, "t", "t", "t")

    def acquire_lease(self, name: str, **_: Any) -> Lease:
        owner = self.leases.get(name)
        if owner is not None and owner != self.holder:
            raise LeaseHeld(
                409, {"lease": {"name": name, "holder": owner}}, "POST /leases"
            )
        self.leases[name] = self.holder
        self.acquired.append(name)
        return self._lease(name, self.holder)

    def renew_lease(self, name: str, **_: Any) -> Lease:
        self.renewed.append(name)
        return self._lease(name, self.holder)

    def release_lease(self, name: str) -> bool:
        self.released.append(name)
        return self.leases.pop(name, None) is not None

    def close(self) -> None:
        self.closed = True


def make_shim(directory: Path) -> Path:
    """Interpretador de teste: descarta ``-I -m <módulo>`` e roda o filho do build."""
    paths = [str(TESTS_DIR)]
    code = (
        "import sys; sys.path[:0] = "
        + json.dumps(paths)
        + "; from quantilica.runner.build_child import main; "
        "sys.exit(main(sys.argv[1:]))"
    )
    shim = directory / "python"
    shim.write_text(
        f"#!/bin/sh\nshift 3\nexec {sys.executable} -I -c '{code}' \"$@\"\n"
    )
    shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
    return shim


@dataclass
class ConvertWorld:
    world: World
    ledger: ConvertLedger
    control: Path
    options_file: Path
    raw: Path = field(init=False)

    def __post_init__(self) -> None:
        self.raw = self.world.folders.raw(SOURCE)

    # --- o que o conversor de mentira faz -------------------------------------

    def configure(self, **options: Any) -> None:
        data = {"source": SOURCE, "control": str(self.control), **options}
        self.options_file.write_text(json.dumps(data), encoding="utf-8")

    def calls(self) -> list[dict[str, Any]]:
        path = self.control / "calls.jsonl"
        if not path.exists():
            return []
        return [json.loads(x) for x in path.read_text().splitlines() if x]

    # --- arquivos e ledger -----------------------------------------------------

    def add(self, name: str, text: str | None = None, *, verified: bool = True) -> str:
        """Grava ``rtn/<name>`` no bruto e o lista como vigente no ledger."""
        content = (text if text is not None else f"conteudo de {name}").encode()
        target = self.raw / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
        digest = hashlib.sha256(content).hexdigest()
        path = f"{SOURCE}/{name}"
        self.ledger.items = [i for i in self.ledger.items if i.path != path]
        self.ledger.items.append(
            CurrentVersion(
                path=path,
                sha256=digest,
                size_bytes=len(content),
                source_id=SOURCE,
                dataset_id="ds1",
                version_id=len(self.ledger.items) + 1,
                gdrive_path=f"{path}.{digest}" if verified else None,
                gdrive_issue=None if verified else "not-verified",
            )
        )
        return path

    def verify(self, name: str) -> None:
        """Passa a versão pendente de ``name`` a verificada."""
        path = f"{SOURCE}/{name}"
        self.ledger.items = [
            CurrentVersion(**{**i.__dict__, "gdrive_issue": None, "gdrive_path": path})
            if i.path == path
            else i
            for i in self.ledger.items
        ]

    def set_contracts(
        self, conversor: int | None, datasets: Mapping[str, int] | None = None
    ) -> None:
        """Grava os contratos que a geração declara para a fonte."""
        path = self.world.folders.geracoes / GENERATION_ID / "geracao.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        data["contratos"] = {
            SOURCE: {
                "conversor": conversor,
                "datasets": dict(datasets or {"ds1": 1}),
                "pacote": "rtn-fetcher",
                "versao": "0.7.6",
            }
        }
        path.write_text(json.dumps(data), encoding="utf-8")

    def last_summary(self) -> dict[str, Any]:
        """O resumo mais recente, pela ordem de gravação (duas rodadas no mesmo
        segundo têm o mesmo ``terminada_em``)."""
        folder = self.world.folders.summaries(SOURCE)
        newest = max(folder.glob("*.json"), key=lambda p: p.stat().st_mtime_ns)
        found: dict[str, Any] = json.loads(newest.read_text(encoding="utf-8"))
        return found

    def parquets(self) -> list[str]:
        folder = self.world.folders.lake_of(SOURCE)
        return sorted(p.name for p in folder.rglob("*.parquet"))


def make_convert_world(
    base: Path,
    *,
    roles: tuple[str, ...] = ("converter",),
    ledger: ConvertLedger | None = None,
    **over: Any,
) -> ConvertWorld:
    ledger = ledger or ConvertLedger()
    options_file = base / "conversor.json"
    environ = {
        "LANG": "C.UTF-8",
        "PATH": os.environ.get("PATH", ""),
        CONFIG_ENV: str(options_file),
    }
    over.setdefault("converters", CONVERTER_REF)
    over.setdefault("environ", environ)
    world = make_world(base, roles=roles, ledger=ledger, **over)
    bin_dir = world.folders.geracoes / GENERATION_ID / "venv" / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    make_shim(bin_dir)
    converted = ConvertWorld(world, ledger, base / "controle", options_file)
    converted.configure()
    return converted


def make_world_for_real_ledger(base: Path) -> World:
    """Rodada só de conversão sobre o ledger embutido de verdade."""
    world = make_world(
        base,
        roles=("converter",),
        ledger=None,
        converters=CONVERTER_REF,
    )
    bin_dir = world.folders.geracoes / GENERATION_ID / "venv" / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    make_shim(bin_dir)
    return world
