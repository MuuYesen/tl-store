"""cTrader Collector mode uses the official client hooks and only read-only leases."""

import asyncio
from types import SimpleNamespace

import pytest
from nautilus_trader import model as m, live
from nautilus_trader.live.clients import ExecutionClient

from tl_store.ctrader import CTraderAccountSession, CTraderConfig
from tl_store.ctrader.factories import CTraderExecutionClientFactory


def test_observation_factory_cannot_acquire_or_forward_trading_commands():
    async def exercise():
        calls = []

        class Native:
            async def acquire(self, **kwargs):
                calls.append(kwargs)
                return self

            async def request(self, name, query):
                calls.append(name)
                return "{}"

            async def mutate(self, query):
                pytest.fail("a mutation reached the native transport")

        options = CTraderConfig(42, ("EURUSD",), ("FX",), read_only=True)
        session = CTraderAccountSession(options)
        session._native = Native()
        with pytest.raises(PermissionError):
            await session.acquire(execution=True)
        lease = await session.acquire()
        with pytest.raises(PermissionError):
            await lease.mutate({})
        with pytest.raises(PermissionError):
            await lease.request("new_order", {})
        await lease.request("orders", {})
        assert calls == [
            dict(execution=False, max_history_records=100000, isolated=False),
            "orders",
        ]
        factory = CTraderExecutionClientFactory(options, session)
        client = factory.create(
            name="CTRADER", config=live.ExecutionClientConfig(), cache=None,
            clock=SimpleNamespace(timestamp_ns=lambda: 2), trader_id=m.TraderId("COLLECTOR-001"),
        )
        assert isinstance(client, ExecutionClient)
        assert await client._generate_mass_status(None) is None
        for name in ("submit_order", "submit_order_list", "modify_order", "cancel_order",
                     "cancel_all_orders", "batch_modify_orders", "batch_cancel_orders"):
            with pytest.raises(PermissionError):
                await getattr(client, "_" + name)(None)

    asyncio.run(exercise())


def test_trendbars_preserve_tick_count_and_new_york_trading_day():
    from datetime import datetime, timezone
    from tl_store.ctrader.bars import trendbar_response

    opened = int(datetime(2026, 7, 1, 21, tzinfo=timezone.utc).timestamp()) * 1_000_000_000
    bar_type = m.BarType.from_str("EURUSD.CTRADER-1-MINUTE-BID-EXTERNAL")
    spec = SimpleNamespace(instrument=SimpleNamespace(price_precision=5), symbol_id=7)
    request = SimpleNamespace(bar_type=bar_type, limit=2, start_ns=None)
    response = {"period": "M1", "symbolId": "7", "trendbar": [{
        "utcTimestampInMinutes": str(opened // 60_000_000_000), "low": "123400",
        "deltaOpen": "1", "deltaHigh": "4", "deltaClose": "2", "volume": "82",
    }]}
    bars, metadata = trendbar_response(
        request, spec, response, end_ns=opened, received_ns=opened + 61_000_000_000,
    )
    assert len(bars) == 1 and isinstance(bars[0], m.Bar)
    assert bars[0].open.as_decimal() == m.Price.from_str("1.23401").as_decimal()
    assert str(bars[0].volume) == "82"
    assert metadata[0].fields == {
        "open_utc_ns": opened, "volume_kind": "ticks", "closed": True,
        "trading_day": "2026-07-02",
    }
    assert metadata[1].fields == {"status": "ok", "complete": True, "next_before_utc_ns": None}


def test_connect_and_account_queries_use_native_funds_without_execution_admission():
    import json
    from decimal import Decimal
    from tl_store.observation_metadata import ObservationMetadata

    async def exercise():
        now = 1_767_000_000_000_000_000
        calls, events = [], []

        class Native:
            account_id, epoch = 81, 3

            async def acquire(self, **kwargs):
                calls.append(("acquire", kwargs))
                assert kwargs["execution"] is False and kwargs["isolated"] is False
                return self

            async def check_epoch(self, epoch, revision):
                assert epoch == 3

            async def next_event(self):
                await asyncio.Future()

            async def funds(self):
                calls.append(("funds", None))
                return json.dumps({
                    "funds": {
                        "account": {"ctid_trader_account_id": 81, "trader_login": 42, "deposit_asset_id": 1},
                        "currency": "USD", "observed_utc_ns": now - 1,
                        "raw": {"balance": "101.50", "equity": "100.00", "used_margin": "10.00",
                                "free_margin": "90.00", "net_unrealized_pnl": "-1.50"},
                    },
                    "raw": {"trader_after": {"trader": {"leverageInCents": "1000"}},
                            "reconcile_after": {"position": [], "order": []},
                            "pnl": {"moneyDigits": 2}},
                })

            async def snapshot(self, *args):
                pytest.fail("native traded startup snapshot called")

            async def mutate(self, *args):
                pytest.fail("native trade mutation called")

        options = CTraderConfig(42, ("EURUSD",), ("FX",), read_only=True, expected_native_account_id=81)
        session = CTraderAccountSession(options)
        session._native = Native()
        factory = CTraderExecutionClientFactory(options, session)
        client = factory.create(
            name="CTRADER", config=live.ExecutionClientConfig(), cache=None,
            clock=SimpleNamespace(timestamp_ns=lambda: now), trader_id=m.TraderId("COLLECTOR-001"),
        )
        client._runtime.bind(asyncio.get_running_loop())
        client._handle_event = events.append
        try:
            await client._runtime.connect()
            event, = events
            assert isinstance(event, m.AccountState)
            assert event.balances[0].total.as_decimal() == Decimal("100")
            supplement, = map(ObservationMetadata.from_dict, event.info["observation_metadata"])
            assert (supplement.ts_event, supplement.ts_init) == (event.ts_event, event.ts_init)
            assert supplement.fields["balance"] == Decimal("101.50")
            assert supplement.fields["unrealized_pnl"] == Decimal("-1.50")
            assert supplement.fields["funds_complete"] is True
            assert await client._generate_position_status_reports(SimpleNamespace(instrument_id=None)) == []
            assert await client._generate_order_status_reports(SimpleNamespace(open_only=True, instrument_id=None)) == []
            assert [entry[0] for entry in calls] == ["acquire", "funds"]
            with pytest.raises(PermissionError):
                await client._query_account(SimpleNamespace(account_id=m.AccountId("CTRADER-99")))
        finally:
            await client._runtime.lifecycle("disconnect")
            client._runtime.dispose()

    asyncio.run(exercise())


def test_partial_quotes_preserve_independent_source_clocks():
    from tl_store.ctrader.factories import CTraderDataClientFactory
    from tl_store.observation_metadata import ObservationMetadata

    options = CTraderConfig(42, ("EURUSD",), ("FX",), read_only=True)
    client = CTraderDataClientFactory(options).create(
        name="CTRADER", config=live.DataClientConfig(), cache=None,
        clock=SimpleNamespace(timestamp_ns=lambda: 3),
    )
    client.transport = SimpleNamespace(epoch=3)
    client._observation_epoch, client._observation_session = 3, "sample"
    spec = SimpleNamespace(symbol_id=1, instrument=SimpleNamespace(id=m.InstrumentId.from_str("EURUSD.CTRADER")))
    outputs = []
    client._handle_data = outputs.append
    client._observation_quote(spec, {"payload": {"bid": "123400", "timestamp": 200}, "received_mono_ns": 1}, 999)
    assert not outputs
    client._observation_quote(spec, {"payload": {"ask": "123401", "timestamp": 201}, "received_mono_ns": 2}, 1000)
    clocked = ObservationMetadata.from_nautilus_data(outputs[0])
    assert clocked.fields["source_utc_ns"] == outputs[1].ts_event == 200_000_000
    client._observation_quote(spec, {"payload": {"bid": "123399"}, "received_mono_ns": 3}, 1001)
    unclocked = ObservationMetadata.from_nautilus_data(outputs[2])
    assert unclocked.fields["source_utc_ns"] is None and unclocked.missing["source_utc_ns"]
    assert outputs[3].ts_event == 0 and outputs[3].ts_init == 1001


def test_request_bars_returns_standard_response_and_explicit_history_terminal():
    from nautilus_trader.core import UUID4
    from tl_store.ctrader.factories import CTraderDataClientFactory
    from tl_store.observation_metadata import ObservationMetadata

    async def exercise():
        end = 1_767_000_000_000_000_000
        options = CTraderConfig(42, ("EURUSD",), ("FX",), read_only=True)
        client = CTraderDataClientFactory(options).create(
            name="CTRADER", config=live.DataClientConfig(), cache=None,
            clock=SimpleNamespace(timestamp_ns=lambda: end + 1),
        )
        instrument = m.InstrumentId.from_str("EURUSD.CTRADER")
        client.contracts = {7: SimpleNamespace(instrument=SimpleNamespace(id=instrument), symbol_id=7)}
        requests, responses = [], []

        class Transport:
            epoch = 3

            async def request(self, operation, params):
                requests.append((operation, params))
                return {"symbolId": "7", "period": "M1", "trendbar": []}

            async def check_epoch(self, epoch):
                assert epoch == self.epoch

        client.transport = Transport()
        client._handle_response = responses.append
        request_id = UUID4()
        request = SimpleNamespace(
            bar_type=m.BarType.from_str("EURUSD.CTRADER-1-MINUTE-BID-EXTERNAL"),
            request_id=request_id, start=None, end=None, start_ns=None, end_ns=end, limit=3,
        )
        await client._request_bars(request)
        response, = responses
        assert isinstance(response, live.BarsResponse) and response.correlation_id == request_id
        assert response.data == []
        terminal, = map(ObservationMetadata.from_dict, response.params["observation_metadata"])
        assert terminal.kind == "history" and terminal.fields["status"] == "empty"
        assert not terminal.fields["complete"]
        assert requests == [("trendbars", {"symbolId": 7, "period": 1, "toTimestamp": end // 1_000_000, "count": 3})]

    asyncio.run(exercise())


def test_unknown_c_trader_fee_omits_only_the_unrepresentable_fill():
    from decimal import Decimal
    from tl_store.ctrader import VerifiedDealEconomics
    from tl_store.ctrader.reports import decode

    async def exercise():
        currency, now = "USD", 1_767_000_000_000_000_000
        options = CTraderConfig(
            42, ("EURUSD",), ("FX",), read_only=True,
            economics=VerifiedDealEconomics(81, 42, 2, currency, "charge_negative", "offline fixture"),
        )
        client = CTraderExecutionClientFactory(options).create(
            name="CTRADER", config=live.ExecutionClientConfig(), cache=None,
            clock=SimpleNamespace(timestamp_ns=lambda: now), trader_id=m.TraderId("COLLECTOR-001"),
        )
        client._account = (81, 42, 2, currency)
        instrument = SimpleNamespace(id=m.InstrumentId.from_str("EURUSD.CTRADER"), price_precision=5)
        client.contracts[7] = SimpleNamespace(symbol_id=7, instrument=instrument)
        fee_known = dict(dealId=1, orderId=3, positionId=4, symbolId=7, volume=120, filledVolume=120,
                         tradeSide="BUY", dealStatus="FILLED", createTimestamp=1000, executionTimestamp=1001,
                         executionPrice="1.23456", moneyDigits=2, commission=-12)
        fee_unknown = dict(fee_known, dealId=2)
        del fee_unknown["commission"]

        async def history(*args):
            return 1000, 1100, [(decode("deal", wire), wire) for wire in (fee_known, fee_unknown)]

        client._history = history
        events = []
        client._handle_event = events.append
        reports = await client._generate_fill_reports(SimpleNamespace(venue_order_id=None))
        report, = reports
        assert isinstance(report, m.FillReport) and str(report.trade_id) == "1"
        assert report.commission.as_decimal() == Decimal("0.12")
        event, = events
        metadata, = event.info["observation_metadata"]
        assert not metadata["fields"]["deals_complete"]
        assert "verified source commission" in metadata["fields"]["deals_unavailable"]

    asyncio.run(exercise())


def test_history_supplements_preserve_the_snapshot_and_confirm_read_coverage():
    from tl_store.observation_metadata import ObservationMetadata

    async def exercise():
        now = 1_767_000_000_000_000_000
        options = CTraderConfig(42, ("EURUSD",), ("FX",), read_only=True)
        client = CTraderExecutionClientFactory(options).create(
            name="CTRADER", config=live.ExecutionClientConfig(), cache=None,
            clock=SimpleNamespace(timestamp_ns=lambda: now), trader_id=m.TraderId("COLLECTOR-001"),
        )
        client._account = (81, 42, 2, "USD")
        events = []
        client._handle_event = events.append
        client._publish([ObservationMetadata(
            "account", ("CTRADER-42",), now - 1, now,
            {"positions_complete": True, "order_history_complete": False, "deals_complete": False}, {},
        )], observed=now - 1, init=now)

        async def history(*args):
            return 1000, 1100, []

        client._history = history
        assert await client._generate_order_status_reports(SimpleNamespace(open_only=False)) == []
        assert await client._generate_fill_reports(SimpleNamespace(venue_order_id=None)) == []
        original, resolved = events[0], events[-1]
        assert resolved is not original and (resolved.ts_event, resolved.ts_init) == (now - 1, now)
        metadata, = resolved.info["observation_metadata"]
        assert metadata["fields"] == {
            "positions_complete": True, "order_history_complete": True, "deals_complete": True,
            "coverage_from_utc_ns": 1_000_000_000, "coverage_to_utc_ns": 1_100_000_000,
        }

    asyncio.run(exercise())
