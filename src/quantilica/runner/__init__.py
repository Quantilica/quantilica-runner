"""Cliente de operação público da Quantilica: ledger e execução de rotinas."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("quantilica-runner")
except PackageNotFoundError:
    __version__ = "0.0.0"

__all__ = ["__version__"]
