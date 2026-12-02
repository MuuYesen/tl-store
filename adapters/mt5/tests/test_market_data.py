from decimal import Decimal

import pytest
from nautilus_trader.model import AssetClass

from tl_store.mt5.market_data import MT5Contract


BTC = dict(name="BTCUSD.a", digits=2, trade_tick_size="0.05", trade_contract_size=10,
           volume_min=".01", volume_max="25", volume_step=".01",
           currency_base="BTC", currency_profit="USD")


def test_contract_uses_native_lots_and_price_tick():
    contract = MT5Contract.from_symbol(BTC, AssetClass.CRYPTOCURRENCY, 1)
    assert contract.instrument.id.symbol.value == "BTCUSD.a"
    assert contract.instrument.price_increment.as_decimal() == Decimal(".05")
    assert contract.instrument.size_increment.as_decimal() == Decimal(".1")
    assert contract.quantity_to_lots("0.2") == Decimal(".02")
    with pytest.raises(ValueError, match="broker"):
        contract.quantity_to_lots("0.15")


def test_recovery_tick_never_gets_a_decision_timestamp_or_inferred_size():
    contract = MT5Contract.from_symbol(BTC, AssetClass.CRYPTOCURRENCY, 1)
    raw = dict(event="quote", symbol="BTCUSD.a", bid="102245.00", ask="102246.25",
               time_msc=1796156000000, gateway_received_ns=1796156000000000003,
               decision_ready=False)
    tick = contract.quote(raw)
    assert tick.ts_event == 1796156000000000000
    assert tick.ts_init == 0
    assert tick.bid_size.as_decimal() == Decimal(0)
    assert contract.quote(dict(raw, decision_ready=True)).ts_init == raw["gateway_received_ns"]
    with pytest.raises(ValueError, match="quote"):
        contract.quote(dict(raw, ask="1"))
