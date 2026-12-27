"""Conversor de mentira do runner, para os testes do build.

Vive num módulo importável porque o ``lake_build`` entrega o conversor às tarefas por
``pickle`` (caminho da classe) e as tarefas são processos ``spawn``. O comportamento
vem de um arquivo JSON apontado por ``QRUNNER_FAKE_CONVERTER``, lido a cada uso, para
que o pai e as tarefas vejam a mesma configuração sem passar estado pelo ``pickle``:

* ``source``: id da fonte (padrão ``fake``);
* ``datasets``: ids que o conversor escreve (padrão ``["ds1"]``);
* ``contract_version``: inteiro, ou ausente para não declarar;
* ``contract_versions``: mapa por dataset (só serve ao teste de contrato);
* ``behavior``: ``ok``, ``slow`` (espera ``seconds`` depois de gravar ``started``),
  ``errors`` (devolve mensagens de erro) ou ``raise``;
* ``behavior_by_dataset``: mapa dataset -> ``behavior``, que vale sobre ``behavior``;
* ``skip``: nomes de arquivos da visão que o conversor não converte (inconvertíveis);
* ``control``: pasta onde ficam ``calls.jsonl`` e, em ``slow``, ``started``.

Escreve um Parquet mínimo por arquivo da visão, com a proveniência no rodapé.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.lake import Planned

CONFIG_ENV = "QRUNNER_FAKE_CONVERTER"
SIDECAR_SUFFIX = ".manifest.json"


@dataclass
class Result:
    converted: int = 0
    skipped: int = 0
    errors: list[str] = field(default_factory=list)


def config() -> dict[str, Any]:
    path = os.environ.get(CONFIG_ENV)
    if not path:
        return {}
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _raw_files(input_dir: Path) -> list[Path]:
    return sorted(
        p
        for p in Path(input_dir).rglob("*")
        if p.is_file() and not p.name.endswith(SIDECAR_SUFFIX)
    )


class FakeConverter:
    """Conversor com ``contract_version`` e comportamento configuráveis."""

    @property
    def source_id(self) -> str:
        return str(config().get("source", "fake"))

    @property
    def contract_version(self) -> int | None:
        value = config().get("contract_version")
        return None if value is None else int(value)

    def datasets(self) -> list[str]:
        return list(config().get("datasets", ["ds1"]))

    def inventory(self, input_dir: Path) -> list[Planned]:
        dataset = self.datasets()[0]
        return [Planned(path, dataset) for path in _raw_files(input_dir)]

    def convert(
        self,
        input_dir: Path,
        lake_dir: Path,
        *,
        datasets: list[str] | None = None,
        force: bool = False,
    ) -> Result:
        cfg = config()
        (dataset,) = datasets or self.datasets()[:1]
        control = Path(cfg["control"]) if cfg.get("control") else None
        if control is not None:
            control.mkdir(parents=True, exist_ok=True)
            with (control / "calls.jsonl").open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"dataset": dataset, "force": force}) + "\n")
        behavior = cfg.get("behavior_by_dataset", {}).get(dataset) or cfg.get(
            "behavior", "ok"
        )
        if behavior == "raise":
            raise ValueError("falha de mentira")
        if behavior == "slow":
            if control is not None:
                (control / "started").write_text(str(os.getpid()), encoding="utf-8")
            time.sleep(float(cfg.get("seconds", 600)))
        result = Result()
        if behavior == "errors":
            result.errors.append("arquivo ruim")
            return result
        for raw in _raw_files(input_dir):
            if raw.name in cfg.get("skip", ()):
                continue
            target = Path(lake_dir) / self.source_id / dataset / f"{raw.stem}.parquet"
            if target.exists() and not force:
                result.skipped += 1
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            table = pa.table({"valor": [1, 2]}).replace_schema_metadata(
                {
                    "quantilica.origin_file": raw.name,
                    "quantilica.origin_sha256": hashlib.sha256(
                        raw.read_bytes()
                    ).hexdigest(),
                }
            )
            pq.write_table(table, target)
            result.converted += 1
        return result


converter = FakeConverter()
