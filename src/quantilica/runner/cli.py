"""Grupo ``runner`` da CLI ``quantilica``: ``run``, ``status`` e ``units``.

A CLI carrega todos os plugins no ``--help`` de topo, então este módulo só importa
``typer`` e a biblioteca padrão no topo; cada comando importa o que usa dentro da
função (nada de ``sqlite3``, ``pydantic`` ou do ledger no ``--help``).

Outros módulos do pacote podem somar comandos ao grupo: cada um expõe
``register(app)`` e entra aqui se existir. Só a ausência do próprio módulo é ignorada;
um erro dentro dele aparece.
"""

from __future__ import annotations

import importlib
import json
import os
import sys
from pathlib import Path
from typing import Annotated, Any

import typer

app = typer.Typer(
    name="runner",
    help="Roda as rotinas de coleta e conversão e mostra o estado da instalação.",
    no_args_is_help=True,
    add_completion=False,
)

PLAN_CHOICES = ("auto", "desligado")
#: Módulos opcionais que registram comandos no grupo (``register(app)``).
OPTIONAL_MODULES = (
    "quantilica.runner.cli_update",
    "quantilica.runner.cli_setup",
    "quantilica.runner.generations.exec",
)

ConfigOption = Annotated[
    Path | None,
    typer.Option(
        "--config",
        help="Arquivo runner.toml (padrão: QUANTILICA_RUNNER_CONFIG ou o do usuário).",
    ),
]


def _err(message: str) -> None:
    typer.echo(message, err=True)


def _load(config: Path | None) -> tuple[Any, Path]:
    """Lê a configuração; erro vira mensagem e saída 78."""
    from quantilica.runner.config import ConfigError, default_config_path, load_config
    from quantilica.runner.sources import known_sources, restricted_sources

    path = Path(os.path.expanduser(config)) if config else default_config_path()
    path = path.absolute()
    try:
        cfg = load_config(
            path,
            known_sources=known_sources(),
            restricted_sources=restricted_sources(),
        )
    except ConfigError as error:
        _err(f"[Erro] {error}")
        raise typer.Exit(78) from None
    for warning in cfg.warnings:
        _err(f"[Aviso] {warning}")
    return cfg, path


def _plan_option(value: str | None) -> str | None:
    if value is not None and value not in PLAN_CHOICES:
        raise typer.BadParameter(f"use {' ou '.join(PLAN_CHOICES)}")
    return value


def _summary_files(folder: Path) -> dict[str, tuple[int, int]]:
    """Cada resumo da pasta com o que o identifica: inode e data."""
    found: dict[str, tuple[int, int]] = {}
    try:
        for path in folder.glob("*.json"):
            info = path.stat()
            found[path.name] = (info.st_ino, info.st_mtime_ns)
    except OSError:
        pass
    return found


def _new_summary(
    folder: Path, before: dict[str, tuple[int, int]]
) -> tuple[Path, dict[str, Any]] | None:
    """O resumo gravado por esta rodada: o arquivo novo ou regravado mais recente.

    Uma rodada retomada reaproveita o ``run_uid`` e regrava o resumo da tentativa
    interrompida: o nome não muda, o inode e a data sim.
    """
    from quantilica.runner.run.summary import read_summary

    now = _summary_files(folder)
    fresh = [folder / name for name, mark in now.items() if before.get(name) != mark]
    for path in sorted(fresh, key=lambda p: p.stat().st_mtime_ns, reverse=True):
        data = read_summary(path)
        if data is not None:
            return path, data
    return None


def _stage_line(name: str, record: dict[str, Any]) -> str:
    seconds = record.get("segundos")
    took = f" ({seconds}s)" if isinstance(seconds, (int, float)) else ""
    reason = f": {record['motivo']}" if record.get("motivo") else ""
    detail = record.get("detalhe")
    more = f" - {detail}" if detail and detail != record.get("motivo") else ""
    return f"{name}: {record.get('estado', '?')}{took}{reason}{more}"


@app.command("run")
def run_command(
    fonte: Annotated[str, typer.Argument(help="Id ou apelido da fonte.")],
    config: ConfigOption = None,
    reconstruir: Annotated[
        bool, typer.Option("--reconstruir", help="Reconverte a fonte inteira.")
    ] = False,
    confirmar_reconstrucao: Annotated[
        bool,
        typer.Option(
            "--confirmar-reconstrucao",
            help="Autoriza a reconstrução que o build pediu por mudança de contrato.",
        ),
    ] = False,
    plano: Annotated[
        str | None,
        typer.Option(
            "--plano",
            callback=_plan_option,
            help="auto ou desligado: se a coleta usa o plano contra o ledger.",
        ),
    ] = None,
    manter_plano: Annotated[
        bool,
        typer.Option("--manter-plano", help="Guarda os arquivos de plano da rodada."),
    ] = False,
    nao_retomar: Annotated[
        bool,
        typer.Option(
            "--nao-retomar",
            help="Descarta a rodada interrompida em vez de retomá-la.",
        ),
    ] = False,
    sem_geracao: Annotated[
        bool,
        typer.Option("--sem-geracao", hidden=True, help="Não reexecuta na geração."),
    ] = False,
    saida_json: Annotated[
        bool, typer.Option("--json", help="Imprime o resumo da rodada em JSON.")
    ] = False,
) -> None:
    """Executa uma rodada da fonte: preparo, coleta, registro, conversão e resumo."""
    cfg, config_path = _load(config)
    from quantilica.runner.paths import Folders
    from quantilica.runner.run import RunOptions, run_source
    from quantilica.runner.sources import resolve_source

    opts = RunOptions(
        reconstruir=reconstruir,
        confirmar_reconstrucao=confirmar_reconstrucao,
        plano=plano,
        manter_plano=manter_plano,
        sem_geracao=sem_geracao,
        nao_retomar=nao_retomar,
        config_path=config_path,
        saida_json=saida_json,
        ao_reexecutar=lambda: reexecuted.append(True),
    )
    reexecuted: list[bool] = []
    folder: Path | None = None
    before: dict[str, tuple[int, int]] = {}
    try:
        source_id = resolve_source(fonte).id
    except Exception:  # fonte desconhecida: o run_source dá a mensagem e o 78
        source_id = None
    if source_id is not None and source_id in cfg.fontes:
        folder = Folders.from_config(cfg).summaries(source_id)
        before = _summary_files(folder)
    if not saida_json:
        typer.echo(f"rodada de {fonte}")
    code = int(run_source(cfg, fonte, opts=opts))
    if reexecuted:
        # O processo da geração em uso já imprimiu o resumo.
        raise typer.Exit(code)
    found = None if folder is None else _new_summary(folder, before)
    if found is not None:
        path, summary = found
        if saida_json:
            typer.echo(json.dumps(summary, ensure_ascii=False, indent=2))
        else:
            for name, record in summary.get("etapas", {}).items():
                if isinstance(record, dict):
                    typer.echo(_stage_line(name, record))
            typer.echo(
                f"rodada {summary.get('run_uid')}: {summary.get('resultado')} "
                f"(saída {code}); resumo em {path}"
            )
    elif not saida_json:
        typer.echo(f"rodada sem resumo (saída {code})")
    raise typer.Exit(code)


@app.command("status")
def status_command(
    config: ConfigOption = None,
    saida_json: Annotated[
        bool, typer.Option("--json", help="Imprime em JSON.")
    ] = False,
    auditar: Annotated[
        bool,
        typer.Option(
            "--auditar",
            help="Acrescenta o tamanho do depósito e os objetos sem versão no ledger.",
        ),
    ] = False,
    sem_geracao: Annotated[
        bool, typer.Option("--sem-geracao", hidden=True, help="Roda neste processo.")
    ] = False,
) -> None:
    """Mostra o estado de cada fonte, a geração em uso e o espaço livre."""
    cfg, config_path = _load(config)
    from quantilica.runner import status as status_module

    placement = status_module.place_status(cfg, sem_geracao=sem_geracao)
    if placement.where == "geracao" and placement.executable is not None:
        flags = (["--json"] if saida_json else []) + (["--auditar"] if auditar else [])
        code = status_module.delegate(
            placement.executable, flags, config_path=config_path
        )
        if code is not None:
            raise typer.Exit(code)
        placement = status_module.Placement("aqui-sem-geracao")
    full = placement.where == "aqui"
    try:
        data = status_module.collect_status(
            cfg, config_path, with_generation=full, audit=auditar and full
        )
    except status_module.StatusError as error:
        _err(f"[Erro] {error}")
        raise typer.Exit(error.exit_code) from None
    if saida_json:
        typer.echo(json.dumps(data, ensure_ascii=False, indent=2))
    else:
        typer.echo(status_module.render(data), nl=False)
        if auditar and not full:
            _err("[Aviso] --auditar precisa da geração em uso; auditoria omitida")
    raise typer.Exit(0)


@app.command("units")
def units_command(
    destino: Annotated[
        Path,
        typer.Option("--destino", help="Pasta onde escrever as unidades do systemd."),
    ],
    config: ConfigOption = None,
    executavel: Annotated[
        Path | None,
        typer.Option(
            "--executavel",
            help="Caminho do quantilica que a unidade executa (padrão: o da geração).",
        ),
    ] = None,
) -> None:
    """Escreve as unidades do systemd; não habilita nem inicia nenhuma."""
    cfg, config_path = _load(config)
    from quantilica.runner.config import ConfigError
    from quantilica.runner.paths import Folders
    from quantilica.runner.units import generate_units

    exe = executavel or (
        Folders.from_config(cfg).current_generation / "venv" / "bin" / "quantilica"
    )
    try:
        written = generate_units(
            cfg,
            Path(os.path.expanduser(destino)),
            executable=exe,
            config_path=config_path,
        )
    except ConfigError as error:
        _err(f"[Erro] {error}")
        raise typer.Exit(78) from None
    for path in written:
        typer.echo(str(path))
    raise typer.Exit(0)


def _register_optional() -> None:
    for name in OPTIONAL_MODULES:
        try:
            module = importlib.import_module(name)
        except ModuleNotFoundError as error:
            if error.name == name:
                continue
            raise
        module.register(app)


_register_optional()


def main() -> None:  # pragma: no cover - atalho para ``python -m``
    app(prog_name="quantilica runner")


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
