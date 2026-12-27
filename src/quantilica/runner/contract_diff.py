"""Versão do contrato de conversão e a regra que diz quando ela mudou.

O contrato de uma fonte tem duas camadas. A versão do conversor, quando ele a declara
nos dois lados da comparação, é a única que conta. Sem ela, vale o mapa de versões por
dataset: uma versão que subiu, que mudou ou um conjunto diferente de datasets pede nova
conversão. A mesma função serve à decisão de converter e à tela de atualização, de modo
que as duas sempre concordam.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


class ContractError(ValueError):
    """Contrato ilegível: versão que não é inteiro positivo ou estrutura errada."""


def _version(value: Any, where: str) -> int:
    if type(value) is not int or value < 1:
        raise ContractError(f"{where}: esperava inteiro >= 1, recebi {value!r}")
    return value


@dataclass(frozen=True)
class ContractSnapshot:
    """Versões do contrato de uma fonte num instante.

    ``conversor`` é ``None`` quando o conversor não declara versão; ``datasets`` é o
    mapa por dataset; ``layout`` é a versão do formato do lake, que não faz parte do
    contrato do conversor e é comparada à parte.
    """

    conversor: int | None
    datasets: Mapping[str, int] = field(default_factory=dict)
    layout: int = 1

    def contratos(self) -> dict[str, Any]:
        """A forma gravada no estado do build (sem o layout)."""
        return {
            "conversor": self.conversor,
            "datasets": dict(sorted(self.datasets.items())),
        }

    @classmethod
    def from_contratos(cls, data: Any, layout: int) -> ContractSnapshot:
        """Lê ``{"conversor": n|null, "datasets": {ds: n}}`` com validação estrita."""
        if not isinstance(data, Mapping):
            raise ContractError("contratos deve ser um objeto")
        unknown = set(data) - {"conversor", "datasets"}
        if unknown:
            raise ContractError(f"contratos com chave desconhecida: {sorted(unknown)}")
        conversor = data.get("conversor")
        if conversor is not None:
            conversor = _version(conversor, "contratos.conversor")
        raw = data.get("datasets", {})
        if not isinstance(raw, Mapping):
            raise ContractError("contratos.datasets deve ser um objeto")
        datasets = {
            str(k): _version(v, f"contratos.datasets.{k}") for k, v in raw.items()
        }
        return cls(conversor, datasets, _version(layout, "layout"))


def contract_changed(antes: ContractSnapshot, depois: ContractSnapshot) -> bool:
    """Verdadeiro quando o contrato de conversão mudou entre os dois instantes.

    O layout não entra: quem decide compara-o à parte.
    """
    if antes.conversor is not None and depois.conversor is not None:
        return antes.conversor != depois.conversor
    return dict(antes.datasets) != dict(depois.datasets)


def layout_changed(antes: ContractSnapshot, depois: ContractSnapshot) -> bool:
    return antes.layout != depois.layout


def declaration_started(antes: ContractSnapshot, depois: ContractSnapshot) -> bool:
    """O conversor passou a declarar versão (antes ``None``, agora com valor)."""
    return antes.conversor is None and depois.conversor is not None


def declaration_dropped(antes: ContractSnapshot, depois: ContractSnapshot) -> bool:
    """O conversor deixou de declarar versão (antes com valor, agora ``None``)."""
    return antes.conversor is not None and depois.conversor is None


def describe_change(antes: ContractSnapshot, depois: ContractSnapshot) -> list[str]:
    """Linhas curtas do que mudou, para a tela de atualização; vazio se nada mudou."""
    lines: list[str] = []
    if contract_changed(antes, depois):
        if antes.conversor is not None and depois.conversor is not None:
            lines.append(f"contrato {antes.conversor} -> {depois.conversor}")
        else:
            for name in sorted(set(antes.datasets) | set(depois.datasets)):
                old, new = antes.datasets.get(name), depois.datasets.get(name)
                if old != new:
                    lines.append(
                        f"datasets: {name} {old or 'novo'} -> {new or 'removido'}"
                    )
    if layout_changed(antes, depois):
        lines.append(f"layout {antes.layout} -> {depois.layout}")
    return lines
