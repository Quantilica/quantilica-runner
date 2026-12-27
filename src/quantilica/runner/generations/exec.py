"""Casca de reexecução: o ``run`` do executável instalado passa à geração.

O ``quantilica`` instalado como ferramenta traz só a CLI e o runner; as fontes vivem na
geração em uso (``<pasta>/geracoes/atual``). Antes de qualquer outra coisa, o ``run``
resolve ``atual`` (sem trava) e, se este processo não é o de uma geração, troca o
processo pelo ``quantilica`` dela com ``os.execve``, num ambiente sem as variáveis que o
fariam enxergar outro Python. A casca não interpreta o ``runner.toml``: só lê onde fica
a pasta de dados, porque quem entende a versão do arquivo é a geração. Sem geração em
uso, nada é trocado e o comando segue neste processo.

A casca não fecha a janela entre resolver ``atual`` e tomar a trava da rodada: isso é do
preparo, que confere de novo depois do ``LOCK_SH`` e reexecuta uma única vez. Por isso,
a casca não passa ``--sem-geracao`` ao ``run`` (ele desligaria essa conferência). O
``status`` não usa a casca: ele delega por conta própria, em ``status.py``, com
``--sem-geracao``, porque só lê.
"""

from __future__ import annotations

import functools
import os
import sys
import tomllib
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from quantilica.runner.config import default_config_path
from quantilica.runner.generations.current import (
    GENERATION_FILE,
    GenerationError,
    resolve_current,
)

CONFIG_ENV = "QUANTILICA_RUNNER_CONFIG"
REEXEC_ENV = "QUANTILICA_RUNNER_REEXEC"
#: Variáveis que fariam o ``quantilica`` da geração enxergar outro ambiente.
FOREIGN_ENV = ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT")
DEFAULT_DATA_FOLDER = "~/.local/share/quantilica"
#: Comandos que a casca cobre.
SHELL_COMMANDS = ("run",)

Execve = Callable[[str, list[str], Mapping[str, str]], Any]


def clean_environment(
    environ: Mapping[str, str], config_path: Path | None = None
) -> dict[str, str]:
    """O ambiente do processo da geração: sem as variáveis de outro Python."""
    env = {k: v for k, v in environ.items() if k not in FOREIGN_ENV}
    if config_path is not None:
        env[CONFIG_ENV] = str(config_path)
    return env


def in_generation(prefix: str | os.PathLike[str] | None = None) -> bool:
    """Este processo é o de uma geração: existe ``geracao.json`` ao lado do ``venv``."""
    here = Path(os.path.realpath(sys.prefix if prefix is None else prefix))
    return (here.parent / GENERATION_FILE).is_file()


def generations_folder(config_path: Path) -> Path | None:
    """``<pasta de dados>/geracoes`` lida do ``runner.toml``, sem validá-lo.

    ``None`` quando o arquivo não pode ser lido: o comando comum dá a mensagem.
    """
    try:
        with open(config_path, "rb") as handle:
            data = tomllib.load(handle)
    except (OSError, ValueError):
        return None
    dados = data.get("dados", {})
    folder = (
        dados.get("pasta", DEFAULT_DATA_FOLDER) if isinstance(dados, dict) else None
    )
    if not isinstance(folder, str):
        return None
    text = os.path.expandvars(os.path.expanduser(folder))
    if "$" in text or not os.path.isabs(text):
        return None
    return Path(text) / "geracoes"


def generation_executable(config_path: Path) -> Path | None:
    """O ``quantilica`` da geração em uso, ou ``None`` sem geração utilizável."""
    base = generations_folder(config_path)
    if base is None:
        return None
    try:
        current = resolve_current(base)
    except GenerationError:
        return None
    executable = current.path / "venv" / "bin" / "quantilica"
    if not (executable.is_file() and os.access(executable, os.X_OK)):
        return None
    return executable


def _arguments(command: str, params: Mapping[str, Any]) -> list[str]:
    """A linha de comando de ``runner <command>`` a partir dos parâmetros já lidos."""
    args: list[str] = [str(params["fonte"])]
    for name, flag in (
        ("reconstruir", "--reconstruir"),
        ("confirmar_reconstrucao", "--confirmar-reconstrucao"),
        ("manter_plano", "--manter-plano"),
        ("nao_retomar", "--nao-retomar"),
        ("saida_json", "--json"),
    ):
        if params.get(name):
            args.append(flag)
    if params.get("plano") is not None:
        args += ["--plano", str(params["plano"])]
    return args


def maybe_reexec(
    command: str,
    params: Mapping[str, Any],
    *,
    environ: Mapping[str, str] | None = None,
    prefix: str | os.PathLike[str] | None = None,
    execve: Execve = os.execve,
) -> bool:
    """Troca este processo pelo da geração em uso, se for o caso.

    Devolve ``False`` quando o comando deve seguir aqui (``--sem-geracao``, já dentro
    de uma geração, reexecução em curso, sem geração utilizável ou ``execve`` que
    falhou). Com ``execve`` real, em caso de sucesso não volta.
    """
    env = os.environ if environ is None else environ
    if params.get("sem_geracao") or env.get(REEXEC_ENV) == "1":
        return False
    if in_generation(prefix):
        return False
    given = params.get("config")
    config_path = (
        Path(os.path.expanduser(given)).absolute()
        if given
        else default_config_path(env).absolute()
    )
    executable = generation_executable(config_path)
    if executable is None:
        return False
    argv = ["quantilica", "runner", command, *_arguments(command, params)]
    argv += ["--config", str(config_path)]
    try:
        sys.stdout.flush()
        sys.stderr.flush()
        execve(str(executable), argv, clean_environment(env, config_path))
    except OSError:
        return False
    return True


def _guard(command: str, callback: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(callback)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        maybe_reexec(command, kwargs)
        return callback(*args, **kwargs)

    return wrapper


def register(app: Any) -> None:
    """Põe a casca na frente do ``run`` do grupo ``runner``."""
    for info in app.registered_commands:
        name = info.name
        if name in SHELL_COMMANDS and info.callback is not None:
            info.callback = _guard(name, info.callback)
