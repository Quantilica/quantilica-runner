"""Rodada de uma fonte: ``run_source`` é o que ``quantilica runner run`` chama.

O pacote leva também os códigos de saída (``exitcodes``) e o resumo (``summary``), que
módulos leves importam; por isso este arquivo só importa o que é leve no topo e carrega
a máquina de etapas (ledger, ``httpx2``) por nome, quando a rodada começa.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

from quantilica.runner.config import RunnerConfig
from quantilica.runner.run.exitcodes import ExitCode

__all__ = ["RunOptions", "run_source"]


@dataclass(frozen=True)
class RunOptions:
    """Opções da linha de comando de ``quantilica runner run``."""

    reconstruir: bool = False
    confirmar_reconstrucao: bool = False
    plano: str | None = None
    manter_plano: bool = False
    sem_geracao: bool = False
    nao_retomar: bool = False
    config_path: Path | None = None
    saida_json: bool = False
    #: Chamado quando a rodada foi reexecutada na geração em uso (o filho já imprimiu).
    ao_reexecutar: Callable[[], None] | None = field(default=None, compare=False)


def run_source(
    cfg: RunnerConfig,
    fonte: str,
    *,
    services: Any | None = None,
    opts: RunOptions | None = None,
) -> ExitCode:
    """Executa uma rodada de ``fonte`` e devolve o código de saída.

    ``services`` é um ``run.context.Services`` (injeção para teste e para
    quem embute o runner).
    """
    pipeline = importlib.import_module("quantilica.runner.run.pipeline")
    return cast(ExitCode, pipeline.run_round(cfg, fonte, services=services, opts=opts))
