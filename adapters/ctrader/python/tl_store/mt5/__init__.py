"""Discover the MT5 Store without importing optional transport dependencies."""
from importlib import import_module


_EXPORTS = {
    "GatewayProfile": ".gateway",
    "MT5Gateway": ".gateway",
    "MT5GatewayError": ".gateway",
    "MT5ReadOnlyCollector": ".readonly",
    "MT5ReadOnlyConfig": ".readonly",
    "MT5StoreConfig": ".store",
}

__all__ = ["build_adapter", *_EXPORTS]


def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(name)
    try:
        return getattr(import_module(_EXPORTS[name], __name__), name)
    except ModuleNotFoundError as error:
        if error.name != "websockets":
            raise
        raise ImportError("MT5 requires the tl-store[mt5] optional dependencies") from error


def build_adapter(config):
    """TradeLearn API 2 entry point. Discovery alone reads no state or network."""
    try:
        from .store import build_adapter as assemble
    except ModuleNotFoundError as error:
        if error.name != "websockets":
            raise
        raise ImportError("MT5 requires the tl-store[mt5] optional dependencies") from error
    return assemble(config)
