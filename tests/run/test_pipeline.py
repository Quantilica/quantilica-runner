"""A ordem das etapas e os módulos que as trazem."""

from __future__ import annotations

import importlib
import inspect

from quantilica.runner.run import pipeline

MODULES = ("stages_prepare", "stages_collect", "stages_convert")


def test_pipeline_complete() -> None:
    """Os três módulos de etapa existem e as etapas rodam na ordem fixa."""
    for name in MODULES:
        importlib.import_module(f"quantilica.runner.run.{name}")
    order = [stage for stage, _ in pipeline.ORDER]
    assert order == [
        "preparo",
        "trava",
        "disco",
        "coleta",
        "registro",
        "conversao",
        "publicacao",
    ]
    for stage in ("preparo", "trava", "disco", "resumo"):
        assert pipeline.BUILTIN[stage].__module__.endswith("stages_prepare")
    # coleta e conversão são carregadas por nome, cada uma do seu módulo
    for stage, module in (
        ("coleta", "stages_collect"),
        ("registro", "stages_collect"),
        ("conversao", "stages_convert"),
    ):
        loaded_module, attribute = pipeline.EXTERNAL[stage]
        assert loaded_module == module
        function = getattr(
            importlib.import_module(f"quantilica.runner.run.{module}"), attribute
        )
        assert callable(function)
        assert list(inspect.signature(function).parameters) == ["ctx"]
    assert pipeline.EXTERNAL_MODULES == ("stages_collect", "stages_convert")


def test_the_conversion_stage_runs_only_for_the_converter_role() -> None:
    roles = dict(pipeline.ORDER)
    assert roles["conversao"] == "converter"
    assert roles["coleta"] == roles["registro"] == "coletar"
    names = [stage for stage, _ in pipeline.ORDER]
    assert names.index("registro") < names.index("conversao")
