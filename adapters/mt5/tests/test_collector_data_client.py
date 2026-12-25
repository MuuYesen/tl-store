"""Exercise collector observations through the installed Nautilus client hooks."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from nautilus_trader.common import Cache, Clock
from nautilus_trader.core import UUID4
from nautilus_trader.live import DataClientConfig
from nautilus_trader.model import AssetClass, BarType, BookType, OrderBookDepth, QuoteTick

from tl_store.mt5 import market_data
from tl_store.mt5.gateway import GatewayProfile, MT5GatewayError
from tl_store.mt5.market_data import MT5DataConfig
from tl_store.observation_metadata import ObservationMetadata


SYMBOL = "BTCUSD.a"
INSTRUMENT = f"{SYMBOL}.MT5"
BASE_MS = 1_780_000_000_000
NS = 10**9


def quote(sequence, *, ready=True):
    received = BASE_MS + sequence * 100
    return dict(event="quote", symbol=SYMBOL, session="s-1", sequence=sequence,
                bid="102245.00", ask="102246.25", time_msc=received + 10_800_000,
                gateway_received_ns=received * 10**6, decision_ready=ready)


class Gateway:
    def __init__(self, profile, token, *, readonly):
        assert readonly
        self.profile = profile
        self.account = {"currency": "USD"}
        self.instruments = {SYMBOL: dict(name=SYMBOL, digits=2, trade_tick_size="0.05", trade_contract_size=10,
                            volume_min=".01", volume_max="25", volume_step=".01",
                            currency_base="BTC", currency_profit="USD")}
        self.events = asyncio.Queue()
        self.commands = []
        self.closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.close()

    async def close(self):
        self.closed = True

    async def subscribe(self, symbol):
        assert symbol == SYMBOL
        self.commands.append("subscribe_quotes")

    async def subscribe_depth(self, symbol):
        assert symbol == SYMBOL
        self.commands.append("subscribe_depth")

    async def unsubscribe_depth(self, symbol):
        assert symbol == SYMBOL
        self.commands.append("unsubscribe_depth")

    async def next_event(self):
        return await self.events.get()

    async def request(self, op, params=None):
        self.commands.append(op)
        if op == "subscribe":
            assert params["execution"] is False
            if params["resume_after"]["sequence"] == 1:
                return dict(execution=False, symbols=[], replay=[quote(3), quote(4)])
            if params["resume_after"]["sequence"] == 10:  # the journal lost row 13 (queue overflow under load)
                return dict(execution=False, symbols=[], replay=[quote(12), quote(14)])
            assert params["resume_after"]["sequence"] in (4, 14)
            return dict(execution=False, symbols=[SYMBOL], active_ea_symbols=[SYMBOL])
        if op == "symbol_sessions":
            return {}
        assert op == "unsubscribe", (op, params)


@pytest.fixture
def clients(monkeypatch):
    gateways, data, responses, instruments = [], [], [], []

    def new_gateway(*args, **kwargs):
        gateway = Gateway(*args, **kwargs)
        gateways.append(gateway)
        return gateway

    monkeypatch.setattr(market_data, "MT5Gateway", new_gateway)

    def create():
        options = MT5DataConfig(GatewayProfile("ws://localhost:8000", 59, "ICMarketsSC-Demo",
                                                  True, (SYMBOL,)), "t" * 32)
        factory = market_data.MT5DataClientFactory(options, AssetClass.CRYPTOCURRENCY,
                                                    expected_currency="USD", collector_mode=True)
        client = factory.create(name="MT5", config=DataClientConfig(), cache=Cache(), clock=Clock.new_test())
        client._output = SimpleNamespace(data=data.append, response=responses.append, instrument=instruments.append)
        client._runtime.bind(asyncio.get_running_loop())
        return client

    return create, gateways, data, responses, instruments


def test_replay_keeps_native_sequence_and_uncalibrated_quotes(clients):
    create, gateways, data, _, instruments = clients

    async def run():
        client = create()
        await client._runtime.connect()
        try:
            command = SimpleNamespace(instrument_id=instruments[0].id,
                                      params={"resume_after": {"session": "s-1", "sequence": 1}})
            await client._runtime.call_awaited("_subscribe_quotes", (command,))
            gateways[0].events.put_nowait(quote(5, ready=False))
            await asyncio.sleep(0)
            expected_utc = ((BASE_MS + 400) * 10**6)
            quotes = [tick for tick in data if isinstance(tick, QuoteTick)]
            metadata = [event.data for event in data if isinstance(
                getattr(event, "data", None), ObservationMetadata) and event.data.kind == "quote"]
            assert [record.fields["source_sequence"] for record in metadata] == [3, 4, 5]
            assert [q.ts_event for q in quotes] == [0, expected_utc, 0]
            assert [q.ts_init for q in quotes] == [(BASE_MS + seq * 100) * 10**6 for seq in range(3, 6)]
            assert all(data[data.index(q) - 1].data.kind == "quote" for q in quotes)
            assert metadata[0].missing["source_utc_ns"] == "broker clock not calibrated"
            gaps = [event.data for event in data if isinstance(
                getattr(event, "data", None), ObservationMetadata) and event.data.kind == "gap"]
            assert len(gaps) == 1 and gaps[0].fields["missing_from"] == gaps[0].fields["missing_to"] == 2
            gateways[0].events.put_nowait(quote(7))
            with pytest.raises(MT5GatewayError, match="QUOTE_GAP") as raised:
                await client._reader
            assert raised.value.diagnostic["next_sequence"] == 7 and raised.value.diagnostic["missing"] >= 1
            assert set(raised.value.diagnostic) == {"previous_session", "next_session", "previous_sequence", "next_sequence", "missing"}
        finally:
            await client._runtime.lifecycle('disconnect')

    asyncio.run(run())


def test_replay_hole_is_reported_as_gap_frame_not_protocol_error(clients):
    create, gateways, data, _, instruments = clients

    async def run():
        client = create()
        await client._runtime.connect()
        try:
            command = SimpleNamespace(instrument_id=instruments[0].id,
                                      params={"resume_after": {"session": "s-1", "sequence": 10}})
            await client._runtime.call_awaited("_subscribe_quotes", (command,))
            records = [event.data for event in data if isinstance(getattr(event, "data", None), ObservationMetadata)]
            quotes = [r.fields["source_sequence"] for r in records if r.kind == "quote"]
            gaps = [r.fields for r in records if r.kind == "gap"]
            assert quotes == [12, 14]
            assert [(g["missing_from"], g["missing_to"]) for g in gaps if "missing_from" in g] == [(11, 11), (13, 13)]
        finally:
            await client._runtime.lifecycle("disconnect")

    asyncio.run(run())


def test_depth_uses_own_connection_and_standard_resting_levels(clients):
    create, gateways, data, _, instruments = clients

    async def run():
        client = create()
        await client._runtime.connect()
        try:
            command = SimpleNamespace(instrument_id=instruments[0].id, book_type=BookType.L2_MBP, depth=10)
            await client._runtime.call_awaited("_subscribe_book_depth", (command,))
            await asyncio.sleep(0)
            assert len(gateways) == 2
            assert "subscribe_depth" not in gateways[0].commands
            raw = dict(event="depth", symbol=SYMBOL, session="depth-s", sequence=7,
                       gateway_received_ns=BASE_MS * 10**6, levels=[
                           dict(type=2, price="3.50", volume=13, volume_real="0.1234567"),
                           dict(type=2, price="3.50", volume=1, volume_real="0.2"),
                           dict(type=1, price="3.55", volume=2, volume_real="0"),
                           dict(type=3, price="0", volume=12, volume_real="12"),
                       ])
            gateways[1].events.put_nowait(raw)
            await asyncio.sleep(0)
            meta, snapshot = data[-2:]
            assert isinstance(snapshot, OrderBookDepth)
            assert snapshot.sequence == 7 and snapshot.ts_event == 0 and snapshot.ts_init == raw["gateway_received_ns"]
            assert str(snapshot.bids[0].size) == "0.3234567"
            assert str(snapshot.asks[0].size) == "2"
            assert len(snapshot.bids) == len(snapshot.asks) == 1
            assert meta.data.fields["source_session"] == "depth-s"
            await client._runtime.call_awaited("_unsubscribe_book_depth", (command,))
            assert gateways[1].closed and not gateways[0].closed
        finally:
            await client._runtime.lifecycle('disconnect')

    asyncio.run(run())


def test_bars_reports_unsupported_price_basis_through_bars_response(clients):
    create, _, _, responses, _ = clients

    async def run():
        client = create()
        await client._runtime.connect()
        try:
            request = SimpleNamespace(
                bar_type=BarType.from_str(f"{INSTRUMENT}-1-MINUTE-MID-EXTERNAL"),
                request_id=UUID4(),
                end=datetime.now(timezone.utc), start=None, limit=10, params={},
            )
            await client._runtime.call_awaited("_request_bars", (request,))
            response, = responses
            summary, = response.params["observation_metadata"]
            assert response.data == []
            assert summary["kind"] == "history" and summary["fields"]["status"] == "unsupported"
        finally:
            await client._runtime.lifecycle('disconnect')

    asyncio.run(run())


def test_bar_page_reads_closed_bars_without_quote_subscription_and_returns_native_volume_and_cursor(clients, monkeypatch):
    from tl_store.mt5 import bar_history

    create, gateways, _, responses, instruments = clients
    # US daylight saving is active; native chart wall time is UTC+3.
    now_ns = 1_780_008_023 * NS
    latest_open = now_ns // NS // 60 * 60
    wall_open = latest_open + 10_800
    monkeypatch.setattr(bar_history.time, "time_ns", lambda: now_ns)

    async def request(self, op, params):
        assert op == "bars_page"
        self.commands.append((op, params))
        return [
            dict(time=wall_open - ago * 60, open="102.22", high="102.25",
                 low="102.10", close="102.11", tick_volume=41 + ago, real_volume=0, spread=2)
            for ago in (3, 2, 1, 0)
        ]

    monkeypatch.setattr(Gateway, "request", request)

    async def run():
        client = create()
        await client._runtime.connect()
        try:
            bar_type = BarType.from_str(f"{instruments[0].id}-1-MINUTE-BID-EXTERNAL")
            requested_end = datetime.fromtimestamp(now_ns // NS + 10, timezone.utc)
            request = SimpleNamespace(bar_type=bar_type, request_id=UUID4(),
                                      start=None, end=requested_end, limit=2, params={})
            await client._runtime.call_awaited("_request_bars", (request,))
            response, = responses
            assert response.end == now_ns + 10 * NS
            assert response.correlation_id == request.request_id
            assert [bar.ts_event for bar in response.data] == [(latest_open - 60) * NS, latest_open * NS]
            assert [str(bar.volume) for bar in response.data] == ["43", "42"]
            assert [str(bar.close) for bar in response.data] == ["102.11", "102.11"]
            older, latest, summary = response.params["observation_metadata"]
            assert older["fields"]["open_utc_ns"] == summary["fields"]["next_before_utc_ns"]
            assert older["fields"]["closed"] is True
            assert latest["fields"]["closed"] is True
            assert summary["fields"]["complete"] is False
            assert gateways[0].commands == []
            assert gateways[1].commands == [
                ("bars_page", dict(symbol=SYMBOL, timeframe=1, end=now_ns // NS + 10_800, count=18)),
            ]
            assert gateways[1].closed and not gateways[0].closed
        finally:
            await client._runtime.lifecycle('disconnect')

    asyncio.run(run())


def test_session_hook_preserves_dst_aware_broker_day(clients, monkeypatch):
    create, _, data, _, instruments = clients
    time_ns = int(datetime(2026, 11, 1, 12, tzinfo=timezone.utc).timestamp()) * NS
    monkeypatch.setattr(market_data.time, "time_ns", lambda: time_ns)

    async def run():
        client = create()
        await client._runtime.connect()
        try:
            command = SimpleNamespace(instrument_id=instruments[0].id)
            await client._runtime.call_awaited("_subscribe_instrument_status", (command,))
            event, = data
            fields = ObservationMetadata.from_nautilus_data(event).fields
            assert fields["timezone"] == "America/New_York"
            assert fields["trading_day"] == "2026-11-01"
            assert fields["daily_close_utc_ns"] - fields["daily_open_utc_ns"] == 25 * 3600 * NS
            await client._runtime.call_awaited("_unsubscribe_instrument_status", (command,))
        finally:
            await client._runtime.lifecycle('disconnect')

    asyncio.run(run())


def test_unsupported_depth_leaves_quotes_active(clients, monkeypatch):
    create, gateways, data, _, instruments = clients

    async def subscribe_depth(self, _):
        raise MT5GatewayError("DEPTH_UNAVAILABLE", "No native order book")

    monkeypatch.setattr(Gateway, "subscribe_depth", subscribe_depth)

    async def run():
        client = create()
        await client._runtime.connect()
        try:
            command = SimpleNamespace(instrument_id=instruments[0].id, book_type=BookType.L2_MBP, depth=10)
            await client._runtime.call_awaited("_subscribe_book_depth", (command,))
            await asyncio.sleep(0)
            depth, = data
            assert depth.data.fields == dict(status="unavailable", reason="unsupported")
            assert gateways[1].closed and not gateways[0].closed
            await client._runtime.call_awaited("_subscribe_quotes", (command,))
            gateways[0].events.put_nowait(quote(1))
            await asyncio.sleep(0)
            metadata, tick = data[-2:]
            assert metadata.data.fields["source_sequence"] == 1
            assert isinstance(tick, QuoteTick)
        finally:
            await client._runtime.lifecycle('disconnect')

    asyncio.run(run())
