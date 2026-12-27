"""Comando ``setup`` do grupo ``runner``.

Só ``typer`` e a biblioteca padrão no topo: o ``--help`` de topo da CLI carrega todos
os plugins. A lógica mora em :mod:`quantilica.runner.setup`.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import TYPE_CHECKING, Annotated

import typer

if TYPE_CHECKING:
    from quantilica.runner.setup import SetupServices


def _terminal_ask(question: str, default: str) -> str:
    suffix = f" [{default}]" if default else ""
    typer.echo(f"{question}{suffix}: ", nl=False)
    try:
        answer = input().strip()
    except EOFError:
        return default
    return answer or default


def build_services() -> SetupServices:
    """Os serviços reais; os testes trocam esta função."""
    from quantilica.runner.setup import SetupServices

    return SetupServices(
        out=typer.echo,
        ask=_terminal_ask if sys.stdin.isatty() else None,
    )


def setup_command(
    pasta: Annotated[
        str | None, typer.Option("--pasta", help="Pasta de dados.")
    ] = None,
    fonte: Annotated[
        list[str] | None,
        typer.Option("--fonte", help="Fonte a ligar (repetível)."),
    ] = None,
    papel: Annotated[
        list[str] | None,
        typer.Option(
            "--papel",
            help=(
                "Papéis de uma fonte, como rtn=coletar,converter. Fontes que "
                "gravam no mesmo caminho com o mesmo conteúdo devem ser coletadas "
                "pelo mesmo host."
            ),
        ),
    ] = None,
    aceito_restricao: Annotated[
        list[str] | None,
        typer.Option(
            "--aceito-restricao",
            help="Aceita as condições de uma fonte de redistribuição restrita.",
        ),
    ] = None,
    indice_quantilica: Annotated[
        str | None, typer.Option("--indice-quantilica", help="Índice da Quantilica.")
    ] = None,
    indice_base: Annotated[
        str | None, typer.Option("--indice-base", help="Índice base (PyPI).")
    ] = None,
    python: Annotated[
        str | None, typer.Option("--python", help="Python gerenciado pedido (3.13).")
    ] = None,
    sem_geracao: Annotated[
        bool, typer.Option("--sem-geracao", help="Não monta a primeira geração.")
    ] = False,
    sem_unidades: Annotated[
        bool, typer.Option("--sem-unidades", help="Não escreve as unidades.")
    ] = False,
    unidades_dir: Annotated[
        Path | None,
        typer.Option("--unidades-dir", help="Pasta das unidades do systemd."),
    ] = None,
    sobrescrever: Annotated[
        bool, typer.Option("--sobrescrever", help="Regrava um runner.toml existente.")
    ] = False,
    sim: Annotated[
        bool, typer.Option("--sim", help="Não pede a confirmação final.")
    ] = False,
    config: Annotated[
        Path | None,
        typer.Option(
            "--config",
            help="Onde gravar o runner.toml (padrão: QUANTILICA_RUNNER_CONFIG "
            "ou o do usuário).",
        ),
    ] = None,
) -> None:
    """Confere os pré-requisitos, grava o runner.toml e monta a primeira geração.

    Não abre o ledger e não ativa nada no systemd: os comandos de ativação são
    impressos para você rodar.
    """
    from quantilica.runner.setup import SetupOptions, run_setup

    services = build_services()
    options = SetupOptions(
        pasta=pasta,
        fontes=list(fonte or []),
        papeis=list(papel or []),
        aceitas=list(aceito_restricao or []),
        indice_quantilica=indice_quantilica,
        indice_base=indice_base,
        python=python,
        sem_geracao=sem_geracao,
        sem_unidades=sem_unidades,
        unidades_dir=Path(unidades_dir).expanduser() if unidades_dir else None,
        sobrescrever=sobrescrever,
        sim=sim,
        config_path=Path(config).expanduser() if config else None,
    )
    outcome = run_setup(options, services)
    if outcome.message and outcome.exit_code != 0:
        typer.echo(outcome.message, err=True)
    raise typer.Exit(outcome.exit_code)


def register(app: typer.Typer) -> None:
    """Soma ``setup`` ao grupo ``runner``."""
    app.command("setup")(setup_command)
