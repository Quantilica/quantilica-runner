"""A geração em uso: resolver ``atual``, ler ``geracao.json`` e conferir o Python.

Módulo mínimo, só com a biblioteca padrão, para o preparo da rodada, a casca do
executável e o ``status`` usarem sem depender do layout completo das gerações.
Aqui só se lê: nada é criado, trocado nem apagado.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

EXIT_FAILED = 1
EXIT_CONFIG = 78

CURRENT_NAME = "atual"
GENERATION_FILE = "geracao.json"
GENERATION_ID = re.compile(r"^[0-9]{8}T[0-9]{6}-[0-9a-f]{8}$")
SUPPORTED_VERSION = 1


class GenerationError(Exception):
    """Base dos erros ao achar ou ler a geração em uso."""

    exit_code = EXIT_CONFIG


class NoGeneration(GenerationError):
    """Não há geração em uso (ou ela não está inteira)."""


class GenerationFileError(GenerationError):
    """O ``geracao.json`` falta, não é legível ou não tem o formato esperado."""


class GenerationPythonMismatch(GenerationError):
    """O Python em execução não é o que a geração fixou."""

    exit_code = EXIT_FAILED


@dataclass(frozen=True)
class Capabilities:
    """O que o ``quantilica`` das fontes aceita, medido uma vez ao montar a geração."""

    check_out: bool = False
    sync_from_plan: bool = False
    sync_force: bool = False
    summary_json: bool = False

    @classmethod
    def from_mapping(cls, data: object) -> Capabilities:
        """Lê ``capacidades``: chave ausente vale falso; não booleano é erro."""
        if data is None:
            return cls()
        if not isinstance(data, Mapping):
            raise GenerationFileError("'capacidades' deve ser um objeto")
        values: dict[str, bool] = {}
        for name in ("check_out", "sync_from_plan", "sync_force", "summary_json"):
            value = data.get(name, False)
            if not isinstance(value, bool):
                raise GenerationFileError(
                    f"capacidades.{name} deve ser verdadeiro ou falso"
                )
            values[name] = value
        return cls(**values)


@dataclass(frozen=True)
class GenerationInfo:
    """O conteúdo de um ``geracao.json`` que quem roda precisa."""

    id: str
    path: Path
    python: str
    capabilities: Capabilities
    data: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class CurrentGeneration:
    """A geração apontada por ``atual``."""

    id: str
    path: Path


def is_generation_id(value: str) -> bool:
    return GENERATION_ID.fullmatch(value) is not None


def resolve_current(base: Path) -> CurrentGeneration:
    """Resolve ``<base>/atual`` (``readlink -f``) sem tomar trava.

    ``base`` é a pasta das gerações. Levanta ``NoGeneration`` quando ``atual`` não
    existe, está quebrada, não aponta para uma pasta de id válido dentro de
    ``base`` ou a pasta não tem ``geracao.json``.
    """
    link = base / CURRENT_NAME
    if not os.path.lexists(link):
        raise NoGeneration(
            f"não há geração em uso: {link} não existe; rode "
            "'quantilica runner update' para montar a primeira"
        )
    try:
        target = Path(os.path.realpath(link, strict=True))
    except OSError as exc:
        raise NoGeneration(
            f"a geração em uso está quebrada: {link} não leva a uma pasta existente "
            f"({exc.strerror or exc})"
        ) from exc
    root = Path(os.path.realpath(base))
    if target.parent != root or not is_generation_id(target.name):
        raise NoGeneration(
            f"{link} aponta para {target}, que não é uma geração de {root}"
        )
    if not target.is_dir():
        raise NoGeneration(f"{target} não é uma pasta")
    if not (target / GENERATION_FILE).is_file():
        raise NoGeneration(
            f"a geração {target.name} não tem {GENERATION_FILE} e não é usável"
        )
    return CurrentGeneration(id=target.name, path=target)


def read_generation(base: Path, generation_id: str) -> GenerationInfo:
    """Lê o ``geracao.json`` de ``<base>/<generation_id>``."""
    if not is_generation_id(generation_id):
        raise GenerationFileError(f"id de geração inválido: {generation_id!r}")
    folder = base / generation_id
    file = folder / GENERATION_FILE
    try:
        text = file.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise GenerationFileError(
            f"a geração {generation_id} não tem {GENERATION_FILE} e não é usável"
        ) from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise GenerationFileError(f"não consegui ler {file}: {exc}") from exc
    try:
        data = json.loads(text)
    except ValueError as exc:
        raise GenerationFileError(f"{file} não é um JSON válido: {exc}") from exc
    if not isinstance(data, dict):
        raise GenerationFileError(f"{file} deve conter um objeto")
    if data.get("versao") != SUPPORTED_VERSION:
        raise GenerationFileError(
            f"{file} tem versão {data.get('versao')!r}; "
            f"só a {SUPPORTED_VERSION} é conhecida"
        )
    if data.get("id") != generation_id:
        raise GenerationFileError(
            f"{file} diz id {data.get('id')!r}, mas a pasta é {generation_id}"
        )
    python = data.get("python")
    if not isinstance(python, str) or not _patch_of(python):
        raise GenerationFileError(
            f"{file}: 'python' deve ser a versão exata, como 3.12.16"
        )
    return GenerationInfo(
        id=generation_id,
        path=folder,
        python=python,
        capabilities=Capabilities.from_mapping(data.get("capacidades")),
        data=data,
    )


def read_current(base: Path) -> GenerationInfo:
    """``resolve_current`` seguido de ``read_generation``."""
    current = resolve_current(base)
    return read_generation(current.path.parent, current.id)


def _patch_of(version: str) -> tuple[int, int, int] | None:
    parts = version.split(".")
    if len(parts) != 3 or not all(p.isascii() and p.isdigit() for p in parts):
        return None
    major, minor, patch = (int(p) for p in parts)
    return major, minor, patch


def check_python(
    geracao_json: GenerationInfo | Mapping[str, Any],
    version_info: Sequence[int] | None = None,
) -> None:
    """Recusa um Python cujo patch difere do fixado na geração.

    ``version_info`` vem injetado nos testes; sem ele vale o do processo.
    """
    if version_info is None:
        import sys

        version_info = tuple(sys.version_info[:3])
    data = (
        geracao_json.data if isinstance(geracao_json, GenerationInfo) else geracao_json
    )
    expected_text = data.get("python")
    expected = _patch_of(expected_text) if isinstance(expected_text, str) else None
    if expected is None:
        raise GenerationFileError(
            f"{GENERATION_FILE}: 'python' deve ser a versão exata, como 3.12.16"
        )
    found = tuple(int(v) for v in version_info[:3])
    if found == expected:
        return
    gen_id = data.get("id", "?")
    found_text = ".".join(str(v) for v in found)
    raise GenerationPythonMismatch(
        f"a geração {gen_id} foi montada com o Python {expected_text} e este "
        f"processo roda o {found_text}. Não use o Python do sistema nem outro "
        "patch: chame o executável da própria geração "
        f"(geracoes/{gen_id}/venv/bin/quantilica) ou rode "
        "'quantilica runner update' para montar uma geração que combine."
    )
