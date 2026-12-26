"""Um mundo de mentira para rodar ``run_source`` em pasta temporária.

Monta a configuração, uma geração de mentira (``geracao.json`` e o link ``atual``) e os
``Services`` com tudo injetado: nenhuma medida de disco, memória ou geração vem da
máquina. Traz também as etapas de coleta de mentira, que dirigem uma ``Collection``
como a etapa de verdade dirigirá, e o alvo que ``run_in_child.py`` chama.
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from quantilica.runner.collection import Full
from quantilica.runner.config import RunnerConfig, parse_config
from quantilica.runner.paths import Folders
from quantilica.runner.run import RunOptions, run_source
from quantilica.runner.run.context import (
    RoundContext,
    Services,
    StageResult,
)

GENERATION_ID = "20261226T141129-ea5302ce"
HOST_ID = "a3f9c21b"
GIB = 2**30


def make_cfg(
    base: Path,
    *,
    source: str = "rtn",
    roles: tuple[str, ...] = ("coletar",),
    limites: Mapping[str, Any] | None = None,
    repeticao: Mapping[str, Any] | None = None,
    fonte: Mapping[str, Any] | None = None,
) -> RunnerConfig:
    raw: dict[str, Any] = {
        "versao": 1,
        "host": {"id": HOST_ID},
        "dados": {"pasta": str(base / "dados")},
        "limites": dict(limites or {}),
        "fontes": {source: {"papel": list(roles), **(fonte or {})}},
    }
    if repeticao:
        raw["repeticao"] = dict(repeticao)
    return parse_config(raw)


def make_generation(folders: Folders, *, python: str | None = None) -> Path:
    """Cria ``geracoes/<id>`` com o ``geracao.json`` e o link ``atual``."""
    version = python or ".".join(str(n) for n in sys.version_info[:3])
    folder = folders.geracoes / GENERATION_ID
    (folder / "venv" / "bin").mkdir(parents=True, exist_ok=True)
    (folder / "geracao.json").write_text(
        json.dumps({"versao": 1, "id": GENERATION_ID, "python": version}),
        encoding="utf-8",
    )
    link = folders.current_generation
    if not link.is_symlink():
        link.symlink_to(GENERATION_ID)
    return folder


class FakeScheduler:
    def __init__(self, accept: bool = True) -> None:
        self.accept = accept
        self.calls: list[dict[str, Any]] = []

    def schedule(
        self,
        fonte: str,
        apos: str,
        unit: str,
        env: Mapping[str, str],
        argv: list[str],
        properties: Mapping[str, str],
    ) -> bool:
        self.calls.append(
            {
                "fonte": fonte,
                "apos": apos,
                "unit": unit,
                "env": dict(env),
                "argv": list(argv),
                "properties": dict(properties),
            }
        )
        return self.accept


class FakeLedger:
    """O que a rodada pede do ledger sem a conversão: abrir e fechar execuções."""

    holder = HOST_ID

    def __init__(self) -> None:
        self.closed_runs: list[tuple[str, str]] = []
        self.closed = False

    def close_run(self, run_uid: str, *, status: str, **_: Any) -> None:
        self.closed_runs.append((str(run_uid), status))

    def close(self) -> None:
        self.closed = True


# --- etapas de coleta de mentira ---------------------------------------------------


def stage_coleta(ctx: RoundContext) -> StageResult:
    collection = ctx.collection
    assert collection is not None
    plan = ctx.folders.rounds(ctx.source.id) / "plano"
    plan.mkdir(parents=True, exist_ok=True)
    collection.check(ctx, out=plan / "bruto.json")
    collection.plan(ctx, raw_plan=plan / "bruto.json", plan=plan / "plano.json")
    synced = collection.sync(ctx, Full())
    # Uma coleta que falha ainda deixa o registro drenar o que foi baixado.
    return StageResult(synced.exit_code, stop=False)


def stage_registro(ctx: RoundContext) -> StageResult:
    collection = ctx.collection
    assert collection is not None
    registered = collection.register(ctx)
    return StageResult(registered.exit_code)


COLLECT_STAGES = {"coleta": stage_coleta, "registro": stage_registro}


@dataclass
class World:
    base: Path
    cfg: RunnerConfig
    folders: Folders
    services: Services
    source: str = "rtn"
    scheduler: FakeScheduler | None = None
    ledger: FakeLedger = field(default_factory=FakeLedger)

    def run(self, opts: RunOptions | None = None) -> int:
        return int(
            run_source(
                self.cfg,
                self.source,
                services=self.services,
                opts=opts or RunOptions(),
            )
        )

    # leituras

    def summaries(self) -> list[dict[str, Any]]:
        folder = self.folders.summaries(self.source)
        return [
            json.loads(path.read_text(encoding="utf-8"))
            for path in sorted(folder.glob("*.json"))
        ]

    def last_summary(self) -> dict[str, Any]:
        found = self.summaries()
        assert found, "nenhum resumo gravado"
        return max(found, key=lambda s: s["terminada_em"])

    def active(self) -> dict[str, Any] | None:
        path = self.folders.active_round(self.source)
        if not path.exists():
            return None
        return json.loads(path.read_text(encoding="utf-8"))


def make_services(
    folders: Folders,
    *,
    collection: Any = None,
    stages: Mapping[str, Callable[[RoundContext], StageResult]] | None = None,
    **over: Any,
) -> Services:
    prefix = folders.geracoes / GENERATION_ID / "venv"
    values: dict[str, Any] = {
        "collection": collection,
        "ledger": FakeLedger(),
        "stages": dict(COLLECT_STAGES) | dict(stages or {}),
        "free_fn": lambda _path: 500 * 10**9,
        "meminfo": lambda: 64 * GIB,
        "cpus": lambda: 8,
        "prefix": prefix,
        "python_version": sys.version_info[:3],
        "environ": {"LANG": "C.UTF-8"},
        "install_signals": False,
        "start_watchdog": False,
        "poll": 0.05,
        "echo": lambda _message: None,
    }
    values.update(over)
    return Services(**values)


def make_world(
    base: Path,
    *,
    collection: Any = None,
    roles: tuple[str, ...] = ("coletar",),
    stages: Mapping[str, Callable[[RoundContext], StageResult]] | None = None,
    limites: Mapping[str, Any] | None = None,
    repeticao: Mapping[str, Any] | None = None,
    fonte: Mapping[str, Any] | None = None,
    generation: bool = True,
    **over: Any,
) -> World:
    cfg = make_cfg(base, roles=roles, limites=limites, repeticao=repeticao, fonte=fonte)
    folders = Folders.from_config(cfg)
    if generation:
        folders.geracoes.mkdir(parents=True, exist_ok=True)
        make_generation(folders)
    scheduler: FakeScheduler | None = None
    if repeticao:
        scheduler = FakeScheduler()
        over.setdefault("scheduler", scheduler)
    services = make_services(folders, collection=collection, stages=stages, **over)
    ledger = (
        services.ledger if isinstance(services.ledger, FakeLedger) else FakeLedger()
    )
    return World(base, cfg, folders, services, scheduler=scheduler, ledger=ledger)


# --- alvo de run_in_child.py ----------------------------------------------------------


def run_in_child(
    collection: Any,
    *,
    base: str,
    roles: tuple[str, ...] = ("coletar",),
    sem_geracao: bool = False,
) -> None:
    """Uma rodada completa num subprocesso, com a coleta de mentira dada."""
    world = make_world(Path(base), collection=collection, roles=tuple(roles))
    code = world.run(RunOptions(sem_geracao=sem_geracao))
    os._exit(code)
