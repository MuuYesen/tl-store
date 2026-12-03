from decimal import Decimal
import time

import pytest
from nautilus_trader.model import AssetClass

from tl_store.mt5.market_data import MT5Contract, MT5QuoteProjector
from tl_store.mt5.gateway import MT5GatewayError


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
    tick = contract.quote(raw, utc_timestamp_ns=raw["time_msc"] * 1_000_000)
    assert tick.ts_event == 1796156000000000000
    assert tick.ts_init == 0
    assert tick.bid_size.as_decimal() == Decimal(0)
    assert contract.quote(dict(raw, decision_ready=True), utc_timestamp_ns=raw["time_msc"] * 1_000_000).ts_init == raw["gateway_received_ns"]
    with pytest.raises(ValueError, match="quote"):
        contract.quote(dict(raw, ask="1"), utc_timestamp_ns=raw["time_msc"] * 1_000_000)


def test_live_bars_start_only_after_two_session_local_clock_observations():
    contract = MT5Contract.from_symbol(BTC, AssetClass.CRYPTOCURRENCY, 1)
    projector = MT5QuoteProjector()
    received = time.time_ns() - 4_000_000
    utc_ms = received // 1_000_000
    raw = dict(event="quote", symbol="BTCUSD.a", bid="102245.00", ask="102246.25",
               time_msc=utc_ms + 10_800_000, gateway_received_ns=received, decision_ready=False)
    assert projector.project(contract, raw) is None
    assert projector.project(contract, dict(raw, decision_ready=True)) is None
    normalized = projector.project(contract, dict(raw, decision_ready=True,
                                                    gateway_received_ns=received + 1_000_000,
                                                    time_msc=raw["time_msc"] + 1))
    assert normalized.ts_event == (utc_ms + 1) * 1_000_000
    assert normalized.ts_init == received + 1_000_000
    assert raw["time_msc"] == utc_ms + 10_800_000
    assert projector.project(contract, raw) is None
    with pytest.raises(MT5GatewayError, match="clock changed"):
        projector.project(contract, dict(raw, decision_ready=True,
                                         gateway_received_ns=received + 2_000_000,
                                         time_msc=raw["time_msc"] + 3_600_002))
    assert MT5QuoteProjector().project(contract, dict(raw, decision_ready=True)) is None


def test_a_delayed_seemingly_live_tick_stays_out_of_native_bars():
    contract = MT5Contract.from_symbol(BTC, AssetClass.CRYPTOCURRENCY, 1)
    projector = MT5QuoteProjector()
    received = time.time_ns() - 30_000_000_000
    raw = dict(event="quote", symbol="BTCUSD.a", bid="102245.00", ask="102246.25",
               time_msc=received // 1_000_000 + 10_800_000, gateway_received_ns=received,
               decision_ready=True)
    assert projector.project(contract, raw) is None
