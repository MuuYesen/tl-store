"""The MT5 status feed pushes Nautilus InstrumentStatus: current state on subscribe, then at each transition."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

from nautilus_trader import model as m

from tl_store.mt5.gateway import MT5GatewayError
from tl_store.mt5.market_status import NS
from tl_store.mt5.status_feed import InstrumentStatusFeed

FULL = [[0, 86400]]
TRADE = [[], FULL, FULL, FULL, FULL, [[0, 23 * 3600 + 55 * 60]], []]
INSTRUMENT = m.InstrumentId.from_str("BTCUSD.MT5")


def report(mode=4):
    return dict(symbol="BTCUSD", trade_mode=mode, server_offset_s=7200, quote=TRADE, trade=TRADE, gateway_received_ns=1)


def utc(day, hour, minute=0, second=0):
    return int(datetime(2026, 12, day, hour, minute, second, tzinfo=timezone.utc).timestamp()) * NS


class Harness:
    def __init__(self, now, reports):
        self.now = now
        self.reports = list(reports)
        self.pushed = []
        self.tasks = []
        self.clock = SimpleNamespace(timestamp_ns=lambda: self.now)
        self._mt5_contracts = {"BTCUSD": SimpleNamespace(instrument=SimpleNamespace(id=INSTRUMENT))}
        self.feed = InstrumentStatusFeed(self, self.request, poll_seconds=30, retry_seconds=5)

    async def request(self, symbol):
        item = self.reports[0] if len(self.reports) == 1 else self.reports.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def _handle_data(self, status):
        self.pushed.append(status)

    def create_task(self, coro, name):
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self.tasks.append(task)
        return task


def test_subscribe_pushes_the_current_state_first_and_again_after_a_reconnect():
    async def scenario():
        h = Harness(utc(12, 12), [report()])  # Saturday: closed
        await h.feed.subscribe("BTCUSD")
        first = h.pushed[0]
        assert isinstance(first, m.InstrumentStatus) and first.instrument_id == INSTRUMENT
        assert first.action == m.MarketStatusAction.CLOSE and first.is_trading is False and first.is_quoting is False
        assert first.ts_event == utc(11, 21, 55)
        fields = h.feed.fields(INSTRUMENT)
        assert fields["next_open_ns"] == utc(13, 22) and fields["action"] == "CLOSE"
        await h.feed.shutdown()
        await h.feed.subscribe("BTCUSD")  # a fresh session pushes the current state again
        assert len(h.pushed) == 2 and h.pushed[1].ts_event == first.ts_event
        await h.feed.shutdown()
    asyncio.run(scenario())


def test_the_loop_pushes_the_transition_when_the_session_opens():
    async def scenario():
        h = Harness(utc(13, 21, 59, 58), [report()])
        await h.feed.subscribe("BTCUSD")
        assert h.pushed[0].action == m.MarketStatusAction.CLOSE
        # The wake-up sleeps until the opening edge on the injected clock, then pushes TRADING.
        h.now = utc(13, 22, 0, 1)
        h.feed._wake.set()
        for _ in range(100):
            if len(h.pushed) > 1:
                break
            await asyncio.sleep(0.02)
        assert [s.action for s in h.pushed] == [m.MarketStatusAction.CLOSE, m.MarketStatusAction.TRADING]
        assert h.pushed[1].is_trading is True and h.pushed[1].ts_event == utc(13, 22)
        await h.feed.shutdown()
    asyncio.run(scenario())


def test_unchanged_state_is_not_repeated_and_a_trade_mode_change_is_pushed():
    async def scenario():
        h = Harness(utc(9, 12), [report()])
        await h.feed.subscribe("BTCUSD")
        h.feed._publish("BTCUSD")
        assert len(h.pushed) == 1
        h.feed.reports["BTCUSD"] = report(mode=0)
        h.feed._publish("BTCUSD")
        assert [s.action for s in h.pushed] == [m.MarketStatusAction.TRADING, m.MarketStatusAction.HALT]
        await h.feed.shutdown()
    asyncio.run(scenario())


def test_report_unavailable_pushes_none_then_recovers_without_inventing_closed():
    async def scenario():
        h = Harness(utc(9, 12), [MT5GatewayError("SESSIONS_UNAVAILABLE", "x"), report()])
        await h.feed.subscribe("BTCUSD")
        first = h.pushed[0]
        assert first.action == m.MarketStatusAction.NONE and first.is_trading is None
        await h.feed._refresh("BTCUSD")
        h.feed._publish("BTCUSD")
        assert h.pushed[-1].action == m.MarketStatusAction.TRADING
        await h.feed.shutdown()
    asyncio.run(scenario())


def test_data_factory_exposes_the_client_it_created_for_status_wiring():
    from nautilus_trader.common import Cache, Clock
    from nautilus_trader.config import DataClientConfig as MarketDataClientConfig
    from nautilus_trader.model import AssetClass
    from tl_store.mt5.gateway import GatewayProfile
    from tl_store.mt5.market_data import MT5DataClientFactory
    from tl_store.mt5.readonly import MT5ReadOnlyConfig

    profile = GatewayProfile("ws://127.0.0.1:1", 1, "S", True, ("BTCUSD",))
    factory = MT5DataClientFactory(MT5ReadOnlyConfig(profile, "t" * 32), AssetClass.CRYPTOCURRENCY, qualification_only=True)
    assert factory.data_client is None
    client = factory.create(name="MT5", config=MarketDataClientConfig(), cache=Cache(), clock=Clock.new_test())
    assert factory.data_client is client and client.instrument_status.fields(INSTRUMENT) is None
    assert client.instrument_status.session_window("BTCUSD") is None
