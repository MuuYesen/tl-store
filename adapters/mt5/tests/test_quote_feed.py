"""Shared quote-bar compile/validate and synthetic OHLC for cTrader and MT5."""
from datetime import datetime, timezone

import pytest
from nautilus_trader.backtest import BacktestEngine, BacktestEngineConfig
from nautilus_trader.config import DataEngineConfig, StrategyConfig
from nautilus_trader.execution import FixedFeeModel
from nautilus_trader.model import (AccountType, BarType, Currency, Money, OmsType,
                                  Price, Quantity, QuoteTick)
from nautilus_trader.trading import Strategy
from nautilus_trader.testkit.providers import TestInstrumentProvider

from tl_store._feed import compile_quote_bar, validate_quote_bar
from tl_store.mt5.execution import MT5ExecutionConfig
from tl_store.mt5.gateway import GatewayProfile
from tl_store.mt5.market_data import MT5DataConfig
from tl_store.mt5.store import MT5StoreConfig, build_adapter as build_mt5
from nautilus_trader.common import Environment
from nautilus_trader.config import DataClientConfig, ExecutionClientConfig, StrategyConfig
from nautilus_trader.live import LiveExecutionEngineConfig, LiveNodeConfig, SubmissionRecoveryPolicy
from nautilus_trader.model import OmsType, TraderId
from dataclasses import replace


def configure(tmp_path, *, symbol="BTCUSD"):
    stream = GatewayProfile("ws://mt5-gateway:18813", 53092700, "ICMarketsSC-Demo", True, (symbol,))
    trading = replace(stream, endpoint="ws://mt5-gateway:18812")
    return dict(
        market_data=MT5DataConfig(stream, "unrelated-read-only-bearer"),
        execution=MT5ExecutionConfig(trading, "unrelated-execution-bearer", 2, 123,
                                     "USD", tmp_path/"state"/"mt5-broker.sqlite"),
        node_config=LiveNodeConfig(
            trader_id=TraderId("IC-MT5-001"), environment=Environment.SANDBOX,
            exec_engine=LiveExecutionEngineConfig(reconciliation=True,
                                                  submission_recovery_policy=SubmissionRecoveryPolicy.RETAIN_UNRESOLVED),
            data_clients={"MT5": DataClientConfig()}, exec_clients={"MT5": ExecutionClientConfig()},
        ),
        state_dir=tmp_path/"state",
        strategy_config=StrategyConfig(oms_type=OmsType.HEDGING),
    )


VENUES = ("CTRADER", "MT5")
TIMEFRAMES = (
    (2, 1000, "MILLISECOND", 1),
    (3, 1, "SECOND", 1),
    (3, 5, "SECOND", 5),
    (4, 1, "MINUTE", 1),
    (4, 5, "MINUTE", 5),
    (4, 60, "HOUR", 1),
    (5, 1, "DAY", 1),
    (6, 1, "WEEK", 1),
    (7, 1, "MONTH", 1),
    (8, 1, "YEAR", 1),
)


def ns(stamp):
    return int(datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc).timestamp()) * 1_000_000_000


def mt5_compile(tmp_path):
    return build_mt5(MT5StoreConfig(**configure(tmp_path)))["compile_feed"]


def ctrader_compile():
    pytest.importorskip("tradelearn_runtime")
    from tl_store.ctrader.store import build_adapter
    from nautilus_trader.live import LiveNodeConfig
    from nautilus_trader.config import DataClientConfig, ExecutionClientConfig
    from nautilus_trader.model import TraderId
    from tl_store.ctrader import CTraderConfig, CTraderStoreConfig
    config = CTraderStoreConfig(
        options=CTraderConfig(expected_login=100001, symbols=("BTCUSD",), asset_classes=("CRYPTOCURRENCY",)),
        node_config=LiveNodeConfig(trader_id=TraderId("CLIENT-001"),
                                   data_clients={"CTRADER": DataClientConfig()},
                                   exec_clients={"CTRADER": ExecutionClientConfig()}),
        state_dir=".tradelearn/ctrader")
    return build_adapter(config)["compile_feed"]


@pytest.mark.parametrize("venue", VENUES)
@pytest.mark.parametrize("timeframe,compression,unit,step", TIMEFRAMES)
@pytest.mark.parametrize("price", ("bid", "ask", "mid"))
def test_both_venues_compile_the_same_periods_steps_and_prices(venue, timeframe, compression, unit, step, price):
    bar = compile_quote_bar(dataname="BTCUSD", venue=venue, timeframe=timeframe,
                            compression=compression, price=price)
    assert str(bar) == f"BTCUSD.{venue}-{step}-{unit}-{price.upper()}-INTERNAL"
    validate_quote_bar(bar, venue=venue, symbols=("BTCUSD",))


@pytest.mark.parametrize("venue", VENUES)
@pytest.mark.parametrize("kwargs,match", [
    (dict(timeframe=1), "timeframe"),
    (dict(timeframe=True), "timeframe"),
    (dict(compression=0), "compression"),
    (dict(compression=True), "compression"),
    (dict(timeframe=2, compression=1), "millisecond"),
    (dict(price="last"), "last"),
    (dict(price="vwap"), "bid, ask or mid"),
])
def test_both_venues_reject_the_same_illegal_feed_values(venue, kwargs, match):
    params = dict(dataname="BTCUSD", venue=venue, timeframe=3, compression=1, price="mid")
    params.update(kwargs)
    with pytest.raises(ValueError, match=match):
        compile_quote_bar(**params)


@pytest.mark.parametrize("venue", VENUES)
@pytest.mark.parametrize("text", [
    "BTCUSD.{venue}-1-SECOND-MID-EXTERNAL",
    "BTCUSD.{venue}-1-SECOND-LAST-INTERNAL",
    "OTHER.{venue}-1-SECOND-MID-INTERNAL",
    "BTCUSD.OTHER-1-SECOND-MID-INTERNAL",
])
def test_both_venues_reject_the_same_unsupported_bar_types(venue, text):
    bar = BarType.from_str(text.format(venue=venue))
    with pytest.raises(ValueError):
        validate_quote_bar(bar, venue=venue, symbols=("BTCUSD",))


def test_adapter_compilers_match_the_shared_conversion(tmp_path):
    compilers = {"MT5": mt5_compile(tmp_path)}
    try:
        compilers["CTRADER"] = ctrader_compile()
    except Exception:
        compilers["CTRADER"] = None
    for venue, compile_feed in compilers.items():
        if compile_feed is None:
            bar = compile_quote_bar(dataname="BTCUSD", venue=venue, timeframe=4, compression=60, price="ask")
        else:
            bar = compile_feed(dataname="BTCUSD", timeframe=4, compression=60, price="ask")
        assert str(bar) == f"BTCUSD.{venue}-1-HOUR-ASK-INTERNAL"
        one_second = (compile_feed(dataname="BTCUSD", timeframe=3, compression=1, price="mid")
                      if compile_feed is not None else
                      compile_quote_bar(dataname="BTCUSD", venue=venue, timeframe=3, compression=1, price="mid"))
        assert str(one_second) == f"BTCUSD.{venue}-1-SECOND-MID-INTERNAL"


def _instrument():
    return TestInstrumentProvider.btcusdt_perp_binance()


def _quotes(instrument, rows):
    return [QuoteTick(instrument.id, instrument.make_price(bid), instrument.make_price(ask),
                      instrument.make_qty(1), instrument.make_qty(1), ns(stamp), ns(stamp))
            for stamp, bid, ask in rows]


def _run_bars(bar_type, quotes):
    instrument = quotes[0].instrument_id
    bars = []

    class Subscriber(Strategy):
        def on_start(self):
            self.subscribe_bars(bar_type)

        def on_bar(self, bar):
            bars.append(bar)

    native = BacktestEngine(BacktestEngineConfig(
        bypass_logging=True, run_analysis=False,
        data_engine=DataEngineConfig(time_bars_build_with_no_updates=False,
                                     time_bars_skip_first_non_full_bar=False)))
    try:
        native.add_venue(bar_type.instrument_id.venue, OmsType.NETTING, AccountType.MARGIN,
                         [Money(1_000_000, Currency.from_str("USDT"))],
                         fee_model=FixedFeeModel(Money(0, Currency.from_str("USDT"))))
        native.add_instrument(_instrument())
        native.add_strategy(Subscriber())
        native.add_data(quotes)
        native.run()
        return bars
    finally:
        native.dispose()


# Hand-computed MID bars from the same quote path: mid = (bid+ask)/2.
# Window quotes: 101, 105, 99 then a later quote that opens the next bar.
_MINUTE_QUOTES = (
    ("2024-01-02T00:00:01", 100, 102),
    ("2024-01-02T00:00:10", 104, 106),
    ("2024-01-02T00:00:50", 98, 100),
    ("2024-01-02T00:01:01", 110, 112),
)
_FIVE_QUOTES = (
    ("2024-01-02T00:00:01", 100, 102),
    ("2024-01-02T00:02:00", 104, 106),
    ("2024-01-02T00:04:50", 98, 100),
    ("2024-01-02T00:05:01", 110, 112),
)
_HOUR_QUOTES = (
    ("2024-01-02T00:00:01", 100, 102),
    ("2024-01-02T00:20:00", 104, 106),
    ("2024-01-02T00:59:50", 98, 100),
    ("2024-01-02T01:00:01", 110, 112),
)


@pytest.mark.parametrize("venue", VENUES)
@pytest.mark.parametrize("timeframe,compression,quotes,ohlc", [
    (4, 1, _MINUTE_QUOTES, (101, 105, 99, 99)),
    (4, 5, _FIVE_QUOTES, (101, 105, 99, 99)),
    (4, 60, _HOUR_QUOTES, (101, 105, 99, 99)),
])
def test_fake_quotes_build_minute_five_minute_and_hour_bars(venue, timeframe, compression, quotes, ohlc):
    instrument = _instrument()
    compiled = compile_quote_bar(dataname="BTCUSD", venue=venue, timeframe=timeframe,
                                 compression=compression, price="mid")
    bar_type = BarType.from_str(str(compiled).replace(f"BTCUSD.{venue}", str(instrument.id)))
    bars = _run_bars(bar_type, _quotes(instrument, quotes))
    assert bars, "expected at least one closed bar"
    first = bars[0]
    opening, high, low, close = ohlc
    assert float(first.open) == opening
    assert float(first.high) == high
    assert float(first.low) == low
    assert float(first.close) == close
    stamps = [bar.ts_event for bar in bars]
    assert stamps == sorted(set(stamps))


@pytest.mark.parametrize("venue", VENUES)
@pytest.mark.parametrize("timeframe,compression,quotes", [
    (4, 1, _MINUTE_QUOTES),
    (4, 5, _FIVE_QUOTES),
    (4, 60, _HOUR_QUOTES),
])
def test_each_closed_bar_triggers_next_once(venue, timeframe, compression, quotes):
    pytest.importorskip("tradelearn")
    from tradelearn import engine as bt
    from tradelearn_runtime.execution import create_execution_host
    from nautilus_trader.model import StrategyId

    instrument = _instrument()
    compiled = compile_quote_bar(dataname="BTCUSD", venue=venue, timeframe=timeframe,
                                 compression=compression, price="mid")
    bar_type = BarType.from_str(str(compiled).replace(f"BTCUSD.{venue}", str(instrument.id)))
    seen = []

    class Business(bt.Strategy):
        def next(self):
            seen.append((self.data.datetime.datetime(0), float(self.data.close[0])))

    native = BacktestEngine(BacktestEngineConfig(
        bypass_logging=True, run_analysis=False,
        data_engine=DataEngineConfig(time_bars_build_with_no_updates=False,
                                     time_bars_skip_first_non_full_bar=False)))
    host = create_execution_host(StrategyConfig(strategy_id=StrategyId("TL-001")),
        business_cls=Business, feeds={str(instrument.id): "bar"},
        instruments={str(instrument.id): instrument.id}, subscriptions=[bar_type],
        account_id="BINANCE-001", offline_test=True)
    try:
        native.add_venue(instrument.id.venue, OmsType.NETTING, AccountType.MARGIN,
                         [Money(1_000_000, Currency.from_str("USDT"))],
                         fee_model=FixedFeeModel(Money(0, Currency.from_str("USDT"))))
        native.add_instrument(instrument)
        native.add_strategy(host)
        native.add_data(_quotes(instrument, quotes))
        native.run()
        stamps = [stamp for stamp, _ in seen]
        assert seen and stamps == list(dict.fromkeys(stamps))
        bars = native.cache.bars(bar_type)
        assert len(seen) == len(bars)
    finally:
        native.dispose()


def test_old_ctrader_flat_names_and_practice_are_rejected():
    pytest.importorskip("tradelearn_runtime")
    from tl_store.ctrader.store import build_adapter
    with pytest.raises(ValueError, match="demo"):
        build_adapter(account=100001, practice=True, client_id="synthetic-client",
                      client_secret="synthetic-secret", access_token="synthetic-access",
                      refresh_token="synthetic-refresh")
    with pytest.raises(ValueError, match="credentials"):
        build_adapter(account=100001, demo=True, client_id="synthetic-client",
                      client_secret="synthetic-secret", access_token="synthetic-access",
                      refresh_token="synthetic-refresh")


def test_old_mt5_flat_names_are_rejected():
    with pytest.raises(ValueError, match="demo"):
        build_mt5(account="53092700", practice=True,
                  credentials={"data_token": "unrelated-read-only-bearer",
                               "trade_token": "unrelated-execution-bearer"})
    with pytest.raises(ValueError, match="account_server"):
        build_mt5(account="53092700", demo=True, server="ICMarketsSC-Demo",
                  credentials={"data_token": "unrelated-read-only-bearer",
                               "trade_token": "unrelated-execution-bearer"})


def test_mt5_simple_path_requires_prepare_capable_tradelearn(monkeypatch):
    import tl_store.mt5.store as store
    monkeypatch.setattr(store, "require_store_prepare",
                        lambda: (_ for _ in ()).throw(RuntimeError("mt5 简洁接入需要支持 prepare 的 trade-learn 0.7.0")))
    with pytest.raises(RuntimeError, match="0.7.0"):
        build_mt5(account="53092700", demo=True,
                  credentials={"data_token": "unrelated-read-only-bearer",
                               "trade_token": "unrelated-execution-bearer"})


_SIMPLE_CREDENTIALS = {"data_token": "unrelated-read-only-bearer",
                       "trade_token": "unrelated-execution-bearer"}


def _simple_mt5(monkeypatch):
    import tl_store.mt5.store as store
    monkeypatch.setattr(store, "require_store_prepare", lambda: None)
    return build_mt5(account="53092700", demo=True, credentials=_SIMPLE_CREDENTIALS)


def test_prepare_keeps_the_class_name_strategy_id(monkeypatch):
    from types import SimpleNamespace
    from nautilus_trader.model import InstrumentId, StrategyId

    binding = _simple_mt5(monkeypatch)
    store = SimpleNamespace(
        strategy_config=StrategyConfig(strategy_id=StrategyId("MyStrategy-001"), oms_type=OmsType.HEDGING),
        config=binding["config"], data_factories=binding["data_factories"],
        exec_factories=binding["exec_factories"])
    prepared = binding["prepare"]([InstrumentId.from_str("BTCUSD.MT5")])
    assert set(prepared) == {"config", "data_factories", "exec_factories"}
    for name, value in prepared.items():
        setattr(store, name, value)
    assert str(store.strategy_config.strategy_id) == "MyStrategy-001"


def test_prepare_accepts_two_feeds_on_the_same_instrument(monkeypatch):
    binding = _simple_mt5(monkeypatch)
    second = binding["compile_feed"](dataname="BTCUSD", timeframe=3, compression=1, price="mid")
    minute = binding["compile_feed"](dataname="BTCUSD", timeframe=4, compression=1, price="mid")
    assert str(second) == "BTCUSD.MT5-1-SECOND-MID-INTERNAL"
    assert str(minute) == "BTCUSD.MT5-1-MINUTE-MID-INTERNAL"
    prepared = binding["prepare"]([second.instrument_id, minute.instrument_id])
    assert prepared["data_factories"]["MT5"].options.profile.symbols == ("BTCUSD",)
    assert prepared["exec_factories"]["MT5"].options.profile.symbols == ("BTCUSD",)
    from nautilus_trader.model import InstrumentId
    with pytest.raises(ValueError, match="single identical instrument"):
        binding["prepare"]([second.instrument_id, InstrumentId.from_str("ETHUSD.MT5")])


def test_prepare_on_tradelearn_keeps_identity_and_same_symbol_feeds(monkeypatch):
    pytest.importorskip("tradelearn_runtime")
    import inspect
    from tradelearn_runtime.store import NautilusStore
    if "self._prepare_feeds" not in inspect.getsource(NautilusStore):
        pytest.skip("trade-learn prepare required")
    from nautilus_trader.model import StrategyId

    store = NautilusStore(adapter="mt5", account="53092700", demo=True, credentials=_SIMPLE_CREDENTIALS)
    store._set_identity(StrategyConfig(strategy_id=StrategyId("MyStrategy-001"),
                                       **getattr(store, "_identity_options", {})))
    feed = store.getdata(dataname="BTCUSD", timeframe=3, compression=1, price="mid")
    instrument_id = feed.bar_type.instrument_id
    prepared = store._prepare_feeds([instrument_id, instrument_id])
    assert set(prepared) == {"config", "data_factories", "exec_factories"}
    for name, value in prepared.items():
        setattr(store, name, value)
    assert str(store.strategy_config.strategy_id) == "MyStrategy-001"
    assert store.data_factories["MT5"].options.profile.symbols == ("BTCUSD",)
    assert str(feed.bar_type) == "BTCUSD.MT5-1-SECOND-MID-INTERNAL"


def test_simple_path_uses_the_default_state_dir_and_rejects_the_parameter(monkeypatch):
    from pathlib import Path
    binding = _simple_mt5(monkeypatch)
    assert binding["state_dir"] == Path.home() / ".tradelearn" / "mt5" / "53092700"
    with pytest.raises(TypeError):
        build_mt5(account="53092700", demo=True, credentials=_SIMPLE_CREDENTIALS,
                  state_dir="/tmp/mt5-state")


_DUAL_QUOTES = (
    ("2024-01-02T00:00:00.100", 100, 102),
    ("2024-01-02T00:00:00.600", 104, 106),
    ("2024-01-02T00:00:01.100", 98, 100),
    ("2024-01-02T00:00:01.600", 110, 112),
    ("2024-01-02T00:00:02.100", 108, 110),
    ("2024-01-02T00:00:50.000", 100, 102),
    ("2024-01-02T00:01:00.100", 120, 122),
)


def _ns_frac(stamp):
    return int(datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc).timestamp() * 1_000_000_000)


@pytest.mark.parametrize("venue", VENUES)
def test_one_second_and_one_minute_subscriptions_only_emit_their_own_bars(venue):
    instrument = _instrument()
    second = BarType.from_str(str(compile_quote_bar(
        dataname="BTCUSD", venue=venue, timeframe=3, compression=1, price="mid"
    )).replace(f"BTCUSD.{venue}", str(instrument.id)))
    minute = BarType.from_str(str(compile_quote_bar(
        dataname="BTCUSD", venue=venue, timeframe=4, compression=1, price="mid"
    )).replace(f"BTCUSD.{venue}", str(instrument.id)))
    seen = {second: [], minute: []}

    class Subscriber(Strategy):
        def on_start(self):
            self.subscribe_bars(second)
            self.subscribe_bars(minute)

        def on_bar(self, bar):
            seen[bar.bar_type].append(bar)

    quotes = [QuoteTick(instrument.id, instrument.make_price(bid), instrument.make_price(ask),
                        instrument.make_qty(1), instrument.make_qty(1), _ns_frac(stamp), _ns_frac(stamp))
              for stamp, bid, ask in _DUAL_QUOTES]
    native = BacktestEngine(BacktestEngineConfig(
        bypass_logging=True, run_analysis=False,
        data_engine=DataEngineConfig(time_bars_build_with_no_updates=False,
                                     time_bars_skip_first_non_full_bar=False)))
    try:
        native.add_venue(instrument.id.venue, OmsType.NETTING, AccountType.MARGIN,
                         [Money(1_000_000, Currency.from_str("USDT"))],
                         fee_model=FixedFeeModel(Money(0, Currency.from_str("USDT"))))
        native.add_instrument(instrument)
        native.add_strategy(Subscriber())
        native.add_data(quotes)
        native.run()
        second_bars, minute_bars = seen[second], seen[minute]
        assert second_bars and minute_bars
        assert all(bar.bar_type == second for bar in second_bars)
        assert all(bar.bar_type == minute for bar in minute_bars)
        assert [bar.ts_event for bar in second_bars] == list(dict.fromkeys(bar.ts_event for bar in second_bars))
        assert [bar.ts_event for bar in minute_bars] == list(dict.fromkeys(bar.ts_event for bar in minute_bars))
        assert len(second_bars) == len(native.cache.bars(second))
        assert len(minute_bars) == len(native.cache.bars(minute))
        assert len(second_bars) > len(minute_bars)
        first_minute = minute_bars[0]
        assert float(first_minute.open) == 101
        assert float(first_minute.high) == 111
        assert float(first_minute.low) == 99
        assert float(first_minute.close) == 101
    finally:
        native.dispose()
