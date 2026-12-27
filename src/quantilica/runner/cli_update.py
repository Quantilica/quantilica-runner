"""Comandos ``update`` e ``lock`` do grupo ``runner``.

Só ``typer`` e a biblioteca padrão no topo: o ``--help`` de topo da CLI carrega todos
os plugins. O que cada comando usa é importado dentro da função.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Annotated, Any

import typer

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2
EXIT_CONFIG = 78
KEEP_DEFAULT = 3

ConfigOption = Annotated[
    Path | None,
    typer.Option(
        "--config",
        help="Arquivo runner.toml (padrão: QUANTILICA_RUNNER_CONFIG ou o do usuário).",
    ),
]


def _err(message: str) -> None:
    typer.echo(message, err=True)


def _terminal_confirm(prompt: str) -> bool:
    typer.echo(prompt, nl=False)
    try:
        answer = input(" ")
    except EOFError:
        return False
    return answer.strip().lower() in {"s", "sim", "y", "yes"}


def _load(config: Path | None) -> Any:
    from quantilica.runner.cli import _load as load_config

    cfg, _ = load_config(config)
    return cfg


def update_command(
    lock: Annotated[
        str | None,
        typer.Option("--lock", help="Lock pronto: arquivo, file:// ou https://."),
    ] = None,
    voltar: Annotated[
        bool, typer.Option("--voltar", help="Volta para a geração anterior.")
    ] = False,
    forcar: Annotated[
        bool, typer.Option("--forcar", help="Remonta mesmo sem mudança no lock.")
    ] = False,
    sim: Annotated[bool, typer.Option("--sim", help="Confirma sem perguntar.")] = False,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Mostra o que mudaria e sai sem criar nada."),
    ] = False,
    manter: Annotated[
        int,
        typer.Option("--manter", min=1, help="Quantas gerações recentes guardar."),
    ] = KEEP_DEFAULT,
    esperar: Annotated[
        str | None,
        typer.Option(
            "--esperar",
            help="Espera as rodadas em curso acabarem por até esta duração (90m).",
        ),
    ] = None,
    config: ConfigOption = None,
) -> None:
    """Monta, confere e troca a geração em uso (ou volta para a anterior)."""
    from quantilica.runner.durations import parse_duration
    from quantilica.runner.generations.lockfile import Uv, uv_environment
    from quantilica.runner.generations.update import (
        UpdateOptions,
        UpdateServices,
        run_update,
    )

    wait: float | None = None
    if esperar is not None:
        try:
            wait = parse_duration(esperar)
        except ValueError as error:
            _err(f"[Erro] --esperar: {error}")
            raise typer.Exit(EXIT_USAGE) from None
    if voltar and lock:
        _err("[Erro] --voltar não combina com --lock")
        raise typer.Exit(EXIT_USAGE)
    cfg = _load(config)
    options = UpdateOptions(
        lock=lock,
        rollback=voltar,
        force=forcar,
        yes=sim,
        dry_run=dry_run,
        keep=manter,
        wait=wait,
    )
    services = UpdateServices(
        uv=Uv(env=uv_environment(os.environ)),
        environ=dict(os.environ),
        out=typer.echo,
        confirm=_terminal_confirm if sys.stdin.isatty() else None,
    )
    outcome = run_update(cfg, options, services)
    if outcome.message:
        if outcome.exit_code == EXIT_OK:
            typer.echo(outcome.message)
        else:
            _err(f"[Erro] {outcome.message}")
    raise typer.Exit(outcome.exit_code)


def lock_command(
    saida: Annotated[
        Path,
        typer.Option("--saida", help="Arquivo onde gravar o pylock.toml publicável."),
    ],
    indice_quantilica: Annotated[
        str | None,
        typer.Option("--indice-quantilica", help="Índice da Quantilica."),
    ] = None,
    indice_base: Annotated[
        str | None, typer.Option("--indice-base", help="Índice base (PyPI).")
    ] = None,
    python: Annotated[
        str | None,
        typer.Option("--python", help="Python gerenciado pedido (3.13 ou 3.13.4)."),
    ] = None,
    config: ConfigOption = None,
) -> None:
    """Resolve as dependências nos índices e grava o ``pylock.toml``.

    Não exige geração. Sem ``--config`` e sem ``runner.toml`` do usuário, o lock tem só
    a CLI e o runner; com a configuração, entram também as fontes ligadas.
    """
    from quantilica.runner.config import IndiceConfig, default_config_path
    from quantilica.runner.generations import lockfile
    from quantilica.runner.generations.current import GenerationError, read_current
    from quantilica.runner.generations.update import source_packages
    from quantilica.runner.paths import Folders

    index = IndiceConfig()
    wanted = python
    packages: list[str] = []
    in_use: str | None = None
    if config is not None or default_config_path().is_file():
        cfg = _load(config)
        index = cfg.indice
        packages = source_packages(cfg)
        wanted = wanted or cfg.indice.python
        try:
            in_use = read_current(Folders.from_config(cfg).geracoes).python
        except GenerationError:
            in_use = None
    base = indice_base or index.base
    quantilica = indice_quantilica or index.quantilica
    environ = dict(os.environ)
    uv = lockfile.Uv(env=lockfile.uv_environment(environ))
    downloads = environ.get("UV_PYTHON_DOWNLOADS", "automatic") != "never"
    try:
        lockfile.require_uv(uv)
        exact = lockfile.resolve_python(
            uv, in_use=in_use, requested=wanted, allow_download=downloads
        )
        text = lockfile.generate_lock(
            uv,
            python=exact,
            requirements=lockfile.lock_requirements(packages),
            index_base=base,
            index_quantilica=quantilica,
        )
        info = lockfile.validate_lock(text)
        target = Path(os.path.expanduser(saida))
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, target)
    except lockfile.LockError as error:
        _err(f"[Erro] {error}")
        raise typer.Exit(EXIT_FAILED) from None
    except OSError as error:
        _err(f"[Erro] não consegui gravar {saida}: {error}")
        raise typer.Exit(EXIT_FAILED) from None
    typer.echo(
        f"lock gravado em {target}: Python {info.python}, "
        f"{len(info.packages)} pacotes, sha256 {info.sha256[:12]}"
    )
    raise typer.Exit(EXIT_OK)


def register(app: typer.Typer) -> None:
    """Soma ``update`` e ``lock`` ao grupo ``runner``."""
    app.command("update")(update_command)
    app.command("lock")(lock_command)
