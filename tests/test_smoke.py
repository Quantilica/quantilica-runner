"""Teste de fumaça do esqueleto: o pacote importa e expõe a versão."""

import quantilica.runner


def test_pacote_importa_e_expoe_versao() -> None:
    assert isinstance(quantilica.runner.__version__, str)
    assert quantilica.runner.__version__
