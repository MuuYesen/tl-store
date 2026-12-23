"""Inert assembly of installed Nautilus data and read-only execution factories."""

from dataclasses import dataclass
from pathlib import Path

from nautilus_trader.live import DataClientConfig, ExecutionClientConfig
from nautilus_trader.model import AssetClass, BarType


def _descriptor(name):
    import json
    from importlib import resources
    return json.loads(resources.files("tl_store").joinpath("descriptors", f"{name}.json").read_text(encoding="utf-8"))


def _from(descriptor, **fields):
    """``(venue, success_account_id, bar_price, volume_unit, account_identity)`` from the adapter's descriptor."""
    identity = descriptor["account_identity"]
    return (descriptor["venue"], identity["account_id_template"].format(**fields), descriptor["bar_price"],
            descriptor["quantity_unit"]["kind"], identity["identity_template"].format(**fields))


_INTERVALS = {
    "1m": "1-MINUTE", "5m": "5-MINUTE", "15m": "15-MINUTE", "30m": "30-MINUTE",
    "1h": "1-HOUR", "4h": "4-HOUR", "1d": "1-DAY",
}


@dataclass(frozen=True)
class ObservationAdapter:
    venue: str
    success_account_id: str
    data_factory: object
    execution_factory: object
    bar_price: str
    volume_unit: str
    account_identity: str
    instruments: tuple[str, ...]

    def market_config(self):
        return DataClientConfig()

    def account_config(self):
        return ExecutionClientConfig()

    def history_types(self, symbols):
        return {
            (label, interval): BarType.from_str(f"{instrument}-{spec}-{self.bar_price}-EXTERNAL")
            for instrument, label in symbols.items() for interval, spec in _INTERVALS.items()
        }


def _mt5(*, endpoint, login, server, demo, currency, symbols, token, history_mode="off", asset_class="CRYPTOCURRENCY"):
    from .mt5.gateway import GatewayProfile
    from .mt5.market_data import MT5DataClientFactory, MT5DataConfig
    from .mt5.native_execution import MT5ExecutionClientFactory, MT5ReadOnlyExecutionConfig

    profile = GatewayProfile(endpoint, login, server, demo, tuple(symbols))
    product = getattr(AssetClass, asset_class)
    market = MT5DataClientFactory(
        MT5DataConfig(profile, token), product, collector_mode=True, expected_currency=currency,
    )
    execution = MT5ExecutionClientFactory(MT5ReadOnlyExecutionConfig(profile, token, currency, product, history_mode))
    venue, account_id, bar_price, unit, identity = _from(
        _descriptor("mt5"), login=login, server=server, environment="demo" if demo else "live")
    return ObservationAdapter(
        venue, account_id, market, execution, bar_price, unit, identity,
        tuple(f"{symbol}.{venue}" for symbol in profile.symbols),
    )


def _ctrader(*, expected_login, native_account_id, live, symbols, limits, client_id, client_secret, grant_id,
             state_path, token_role):
    from .ctrader import CTraderAccountSession, CTraderConfig, CTraderCredentials
    from .ctrader import CTraderDataClientFactory, CTraderExecutionClientFactory

    credentials = CTraderCredentials(client_id, client_secret, state_path=state_path, grant_id=grant_id, role=token_role)
    config = CTraderConfig(
        expected_login=expected_login, expected_native_account_id=native_account_id, live=live,
        symbols=tuple(symbols), resolve_asset_classes=True, credentials=credentials, read_only=True, **limits,
    )
    session = CTraderAccountSession(config)
    venue, account_id, bar_price, unit, identity = _from(
        _descriptor("ctrader"), login=expected_login, native_account_id=native_account_id,
        environment="live" if live else "demo")
    return ObservationAdapter(
        venue, account_id, CTraderDataClientFactory(config, session),
        CTraderExecutionClientFactory(config, session), bar_price, unit, identity,
        tuple(f"{symbol}.{venue}" for symbol in config.symbols),
    )


_BUILDERS = {
    "mt5": (_mt5, frozenset({"token"})),
    "ctrader": (_ctrader, frozenset({"client_id", "client_secret"})),
}


def observation_secret_fields(adapter):
    try:
        return _BUILDERS[adapter][1]
    except KeyError:
        raise ValueError("No installed read-only observation configuration for this adapter") from None


def build_observation_adapter(adapter, options):
    observation_secret_fields(adapter)
    return _BUILDERS[adapter][0](**options)
