"""Regra de duas camadas do contrato de conversão."""

from __future__ import annotations

import pytest

from quantilica.runner.contract_diff import (
    ContractError,
    ContractSnapshot,
    contract_changed,
    declaration_dropped,
    declaration_started,
    describe_change,
    layout_changed,
)


def snap(
    conversor: int | None = None,
    datasets: dict[str, int] | None = None,
    layout: int = 1,
) -> ContractSnapshot:
    return ContractSnapshot(conversor, datasets or {}, layout)


# --- contrato do conversor ------------------------------------------------------


def test_converter_version_change_is_a_contract_change() -> None:
    assert contract_changed(snap(2), snap(3))


def test_converter_version_equal_is_unchanged() -> None:
    assert not contract_changed(snap(3), snap(3))


def test_converter_version_wins_over_dataset_map() -> None:
    antes = snap(3, {"ds1": 1})
    depois = snap(3, {"ds1": 2, "ds2": 1})
    assert not contract_changed(antes, depois)


def test_converter_version_change_ignores_equal_dataset_map() -> None:
    assert contract_changed(snap(2, {"ds1": 1}), snap(3, {"ds1": 1}))


# --- contrato só de dataset -----------------------------------------------------


def test_dataset_version_raised_without_converter_version() -> None:
    antes = snap(None, {"ds1": 2, "ds2": 1})
    depois = snap(None, {"ds1": 3, "ds2": 1})
    assert contract_changed(antes, depois)
    assert describe_change(antes, depois) == ["datasets: ds1 2 -> 3"]


def test_dataset_set_changed_without_converter_version() -> None:
    assert contract_changed(snap(None, {"ds1": 1}), snap(None, {"ds1": 1, "ds2": 1}))
    assert contract_changed(snap(None, {"ds1": 1, "ds2": 1}), snap(None, {"ds1": 1}))


def test_dataset_map_equal_is_unchanged() -> None:
    assert not contract_changed(snap(None, {"ds1": 1}), snap(None, {"ds1": 1}))
    assert not contract_changed(snap(), snap())


# --- uma só camada declarada ----------------------------------------------------


def test_first_declaration_falls_back_to_the_dataset_map() -> None:
    antes, depois = snap(None, {"ds1": 1}), snap(2, {"ds1": 1})
    assert declaration_started(antes, depois)
    assert not contract_changed(antes, depois)
    assert contract_changed(snap(None, {"ds1": 1}), snap(2, {"ds1": 2}))


def test_dropped_declaration_falls_back_to_the_dataset_map() -> None:
    antes, depois = snap(2, {"ds1": 1}), snap(None, {"ds1": 1})
    assert declaration_dropped(antes, depois)
    assert not contract_changed(antes, depois)
    assert contract_changed(snap(2, {"ds1": 1}), snap(None, {"ds1": 2}))


def test_layout_is_compared_apart_from_the_contract() -> None:
    antes, depois = snap(2, layout=1), snap(2, layout=2)
    assert layout_changed(antes, depois)
    assert not contract_changed(antes, depois)


def test_describe_change_for_the_converter() -> None:
    assert describe_change(snap(2), snap(3)) == ["contrato 2 -> 3"]
    assert describe_change(snap(3), snap(3)) == []


# --- leitura do estado ----------------------------------------------------------


def test_contratos_round_trip() -> None:
    original = snap(3, {"b": 2, "a": 1}, layout=1)
    again = ContractSnapshot.from_contratos(original.contratos(), 1)
    assert again == original


@pytest.mark.parametrize(
    "data",
    [
        {"conversor": 0, "datasets": {}},
        {"conversor": True, "datasets": {}},
        {"conversor": "2", "datasets": {}},
        {"conversor": 1, "datasets": {"ds": 0}},
        {"conversor": 1, "datasets": []},
        {"conversor": 1, "outra": 1},
        [],
    ],
)
def test_from_contratos_rejects_invalid_versions(data: object) -> None:
    with pytest.raises(ContractError):
        ContractSnapshot.from_contratos(data, 1)
