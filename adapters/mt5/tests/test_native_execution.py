import asyncio
import time
from decimal import Decimal
from types import SimpleNamespace

import pytest
from nautilus_trader import model as m
from nautilus_trader.common import Cache, Clock, OrderFactory
from nautilus_trader.config import ExecutionClientConfig
from nautilus_trader.live.clients import ExecutionClient, ExecutionClientFactory

from test_execution import run_case, DEAL, FIXTURE_STAMP_MS, ORDER
from tl_store.mt5.gateway import MT5GatewayError
from tl_store.mt5.native_execution import MT5ExecutionClientFactory


def native_client(config):
    factory = MT5ExecutionClientFactory(config)
    assert isinstance(factory, ExecutionClientFactory)
    clock = Clock.new_test()
    trader = m.TraderId("IC-MT5-001")
    client = factory.create(name="MT5", config=ExecutionClientConfig(), cache=Cache(),
                            clock=clock, trader_id=trader)
    assert isinstance(client, ExecutionClient)
    assert client.account_id == m.AccountId("MT5-53092700")
    assert client.oms_type == m.OmsType.HEDGING
    return client, OrderFactory(trader, m.StrategyId("IC-MT5-001"), clock)


def observe_native_outputs(client):
    outputs = []
    for name in ("_handle_instrument", "generate_account_state", "generate_order_denied",
                 "generate_order_submitted", "generate_order_accepted", "generate_order_filled",
                 "generate_order_rejected", "generate_order_canceled", "generate_order_cancel_rejected"):
        setattr(client, name, lambda *args, output=name: outputs.append((output, args)))
    return outputs


def buy(factory, order_id):
    order = factory.market(m.InstrumentId.from_str("BTCUSD.MT5"), m.OrderSide.BUY,
                           m.Quantity.from_str("0.02"), time_in_force=m.TimeInForce.IOC,
                           client_order_id=m.ClientOrderId(order_id))
    return SimpleNamespace(order=order, position_id=None, params=None)


def test_native_cancel_reads_broker_history_and_projects_partial_fill_before_cancel(tmp_path):
    working = asyncio.Event()
    canceled = False

    def broker(op, params, default):
        nonlocal canceled
        if op == "send":
            if params["request"]["action"] == 1:
                return dict(retcode=10008, order=77, deal=0)
            canceled = True
            return dict(retcode=10009, order=77, deal=0)
        if op == "orders" and params == {"ticket": 77}:
            return [dict(ORDER, state=3, comment="C01")]
        if op == "history_orders" and "ticket" in params:
            working.set()
            return [dict(default[0], state=2, volume_current="0.01")] if canceled else []
        if op == "deals" and "order" in params:
            return [dict(default[0], volume="0.01")] if canceled else []
        return default

    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        submit = buy(orders, "C01")
        order = submit.order
        venue = m.VenueOrderId("77")
        client.cache = SimpleNamespace(order=lambda _: order, venue_order_id=lambda _: venue)
        cancel = SimpleNamespace(trader_id=order.trader_id, strategy_id=order.strategy_id,
                                 instrument_id=order.instrument_id, client_order_id=order.client_order_id,
                                 venue_order_id=None, params=None)
        await client._connect()
        task = asyncio.create_task(client._submit_order(submit))
        try:
            await asyncio.wait_for(working.wait(), 1)
            await client._cancel_order(cancel)
            await task
            names = [name for name, _ in outputs]
            assert names.index("generate_order_filled") < names.index("generate_order_canceled")
            assert "generate_order_cancel_rejected" not in names
            assert [params["request"]["action"] for op, params in calls if op == "send"] == [1, 8]
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            await client._disconnect()

    run_case(tmp_path, scenario, clock_facts=True, broker=broker)


def test_factory_publishes_real_native_fill_from_broker_facts_and_normalizes_time(tmp_path):
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            await client._submit_order(buy(orders, "C01"))
            names = [name for name, _ in outputs]
            assert names == ["_handle_instrument", "generate_account_state", "generate_order_submitted",
                             "generate_order_accepted", "generate_order_filled"]
            event = outputs[-1][1]
            assert event[1:4] == (m.VenueOrderId("77"), m.PositionId("999"), m.TradeId("78"))
            assert event[4].as_decimal() == Decimal("0.02")
            assert event[-1] == FIXTURE_STAMP_MS * 1_000_000
            assert sum(op == "send" for op, _ in calls) == 1
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True)


def test_native_pre_send_gateway_failure_denies_and_leaves_nothing_in_flight(tmp_path):
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            real = client.transport.broker_clock.require_ready

            def unavailable():
                raise MT5GatewayError("UNAVAILABLE", "The gateway did not answer the query")
            client.transport.broker_clock.require_ready = unavailable
            await client._submit_order(buy(orders, "C01"))
            assert [name for name, _ in outputs][-1] == "generate_order_denied"
            assert "generate_order_submitted" not in [name for name, _ in outputs]
            assert not any(op == "send" for op, _ in calls)
            client.transport.broker_clock.require_ready = real
            await client._submit_order(buy(orders, "C02"))
            assert [name for name, _ in outputs][-1] == "generate_order_filled"
            assert sum(op == "send" for op, _ in calls) == 1
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True)


def test_native_unknown_outcome_leaves_submitted_and_latches(tmp_path):
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                await client._submit_order(buy(orders, "C01"))
            assert [name for name, _ in outputs][-1] == "generate_order_submitted"
            assert client._account_observation_task is None
            with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                await client._submit_order(buy(orders, "C02"))
            assert sum(op == "send" for op, _ in calls) == 1
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True, replies={"deals": []})


def test_native_execution_waits_for_actual_fresh_clock_evidence(tmp_path):
    async def scenario(config, calls):
        client, _ = native_client(config)
        outputs = observe_native_outputs(client)
        with pytest.raises(MT5GatewayError, match="CLOCK_UNVERIFIED"):
            await client._connect()
        assert not outputs
        assert not any(op == "send" for op, _ in calls)
    run_case(tmp_path, scenario)


def test_native_filled_order_refuses_terminal_facts_before_calibrated_utc_epoch(tmp_path):
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                await client._submit_order(buy(orders, "C01"))
            assert [name for name, _ in outputs][-1] == "generate_order_submitted"
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True, replies={"deals": [dict(DEAL, time_msc=1)]})


def test_native_factory_assembles_in_the_official_live_node_without_connecting(tmp_path):
    from nautilus_trader.common import Environment, LoggerConfig
    from nautilus_trader.live import LiveNode, LiveNodeConfig

    async def scenario(config, calls):
        node = LiveNode.build(
            "MT5-OFFLINE",
            LiveNodeConfig(environment=Environment.SANDBOX, trader_id=m.TraderId("IC-MT5-001"),
                           logging=LoggerConfig(bypass_logging=True), data_clients={},
                           exec_clients={"MT5": ExecutionClientConfig()}),
            exec_factories={"MT5": MT5ExecutionClientFactory(config)},
        )
        assert isinstance(node, LiveNode)
        assert calls == []
        assert not config.intent_path.exists()
    run_case(tmp_path, scenario)


def test_native_duplicate_retains_original_order_state(tmp_path):
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            await client._submit_order(buy(orders, "C01"))
            assert outputs[-1][0] == "generate_order_filled"
            with pytest.raises(ValueError, match="Duplicate"):
                await client._submit_order(buy(orders, "C01"))
            assert outputs[-1][0] == "generate_order_filled"
            assert sum(op == "send" for op, _ in calls) == 1
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True)


def test_native_output_failure_keeps_confirmed_broker_intent_latched(tmp_path):
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)

        def unavailable(*_args):
            raise RuntimeError("native event queue failed")

        client.generate_order_filled = unavailable
        try:
            await client._connect()
            with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                await client._submit_order(buy(orders, "C01"))
            assert outputs[-1][0] == "generate_order_accepted"  # accepted before the fill that could not be queued
        finally:
            await client._disconnect()
        with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
            await native_client(config)[0]._connect()
        assert sum(op == "send" for op, _ in calls) == 1
    run_case(tmp_path, scenario, clock_facts=True)


def test_native_mass_status_returns_scoped_closed_lifecycle_and_reconnect_rechecks(tmp_path):
    async def scenario(config, calls):
        for _ in range(2):
            client, _ = native_client(config)
            outputs = observe_native_outputs(client)
            try:
                await client._connect()
                assert [name for name, _ in outputs] == ["_handle_instrument", "generate_account_state"]
                reports = await client._generate_mass_status(60)
                assert isinstance(reports, m.ExecutionMassStatus)
                assert reports.lookback_start is not None and reports.reports_complete
                assert set(reports.order_reports) == {m.VenueOrderId("77"), m.VenueOrderId("88")}
                assert {fill.trade_id for rows in reports.fill_reports.values() for fill in rows} == {
                    m.TradeId("78"), m.TradeId("89"),
                }
                assert not reports.position_reports
            finally:
                await client._disconnect()
        assert sum(op == "positions" for op, _ in calls) == 10
        assert not any(op == "send" for op, _ in calls)

    run_case(tmp_path, scenario, clock_facts=True, close_history=True)


def test_native_reconnect_refuses_complete_history_with_unproven_utc_span(tmp_path):
    async def scenario(config, calls):
        client, _ = native_client(config)
        outputs = observe_native_outputs(client)
        with pytest.raises(MT5GatewayError, match="Historical MT5 time predates"):
            await client._connect()
        assert not outputs
        assert not any(op == "send" for op, _ in calls)
    run_case(tmp_path, scenario, clock_facts=True, close_history=True, uncalibrated_history=True)


def test_recovered_native_position_uses_persisted_fill_time_and_identity(tmp_path):
    from dataclasses import replace
    from test_execution import ORDER
    reports = []
    replies = {"orders": []}
    native_time = FIXTURE_STAMP_MS + 10_800_000

    async def scenario(config, calls):
        options = replace(config, recover_owned_position=True, on_startup_positions=reports.append)
        client, orders = native_client(options)
        observe_native_outputs(client)
        await client._connect()
        try:
            await client._submit_order(buy(orders, "C01"))
        finally:
            await client._disconnect()
        replies.update(
            positions=[dict(identifier=999, ticket=999, type=0, symbol="BTCUSD", magic=123,
                            volume="0.02", price_open="61000.00", time_update_msc=native_time)],
            history_orders=[dict(ORDER, type_filling=1, time_setup_msc=native_time-1, time_done_msc=native_time)],
        )
        await client._connect()
        try:
            assert reports[0] == ()
            position, = reports[1]
            assert (str(position.venue_position_id), position.position_side, position.quantity.as_decimal(),
                    position.ts_last) == ("999", m.PositionSide.LONG, Decimal("0.02"), FIXTURE_STAMP_MS * 1_000_000)
            mass = await client._generate_mass_status(5)
            assert mass.order_reports[m.VenueOrderId("77")].client_order_id == m.ClientOrderId("C01")
            assert sum(op == "send" for op, _ in calls) == 1
        finally:
            await client._disconnect()

    run_case(tmp_path, scenario, replies=replies, clock_facts=True)


@pytest.mark.parametrize(("state", "ticket", "accepted"), [(0, 77, False), (1, 77, True), (1, 99, False)])
def test_placed_transaction_is_independent_of_terminal_polling(tmp_path, state, ticket, accepted):
    observed = []

    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        client.generate_order_accepted = lambda *args: observed.append(
            (args[-1], ("deals", {"order": 77}) in calls))
        try:
            await client._connect()
            await client._submit_order(buy(orders, "C01"))
            if accepted:
                assert observed == [((FIXTURE_STAMP_MS - 1) * 1_000_000, False)]  # announced as placed: at once
            else:
                # Never announced as placed: accepted from the confirmed outcome (after the deals query), before
                # the fill, so the order always has OrderAccepted ahead of OrderFilled.
                assert len(observed) == 1 and observed[0][1] is True
                names = [name for name, _ in outputs]
            assert outputs[-1][0] == "generate_order_filled"
        finally:
            await client._disconnect()

    event = dict(symbol="BTCUSD", order=ticket, transaction_type=1, order_state=state,
                 client_order_id="C01", magic=123, time_setup_msc=FIXTURE_STAMP_MS + 10_800_000 - 1)
    run_case(tmp_path, scenario, clock_facts=True, transactions=[event])


def test_account_query_reads_the_account_once_and_publishes_the_standard_state(tmp_path):
    async def scenario(config, calls):
        client, _ = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            before = len(calls)
            await client._query_account(None)
            assert calls[before:] == [('account', {})]  # one standard account read, no positions request
            assert outputs[-1][0] == "generate_account_state" and len(outputs[-1][1]) == 4  # no adapter-private info
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True)


def test_verified_fill_schedules_a_nonblocking_account_read(tmp_path):
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            await client._submit_order(buy(orders, "C01"))
            assert outputs[-1][0] == "generate_order_filled"
            await asyncio.wait_for(client._account_observation_task, timeout=1)
            assert outputs[-1][0] == "generate_account_state"
            assert calls[-1] == ("account", {})
            assert sum(op == "send" for op, _ in calls) == 1
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True)


def test_fill_during_account_read_coalesces_and_disconnect_cancels(tmp_path):
    async def scenario(config, _calls):
        client, _ = native_client(config)
        observe_native_outputs(client)
        await client._connect()
        cycle_started, unpause = asyncio.Event(), asyncio.Event()
        observed = []

        async def read(gateway):
            observed.append(gateway)
            cycle_started.set()
            await unpause.wait()

        client._observe_account = read
        try:
            client._schedule_account_observation()
            await cycle_started.wait()
            task = client._account_observation_task
            for _ in range(10):
                assert client._schedule_account_observation() is task
            baseline = asyncio.create_task(client._query_account(None))
            await asyncio.sleep(0)
            assert observed == [client.transport.gateway]
            unpause.set()
            await asyncio.wait_for(baseline, timeout=1)
            assert observed == [client.transport.gateway] * 2

            cycle_started.clear()
            unpause.clear()
            pending = client._schedule_account_observation()
            await cycle_started.wait()
            await client._disconnect()
            assert pending.cancelled()
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True)



def test_account_mismatch_preserves_periodic_error_and_publishes_no_sample(tmp_path, caplog):
    replies = {}

    async def scenario(config, calls):
        client, _ = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            before = len(outputs)
            replies["account"] = dict(login=99, server=config.profile.server, trade_mode=0,
                                      margin_mode=2, currency="USD")
            with pytest.raises(MT5GatewayError, match="ACCOUNT_MISMATCH"):
                await client._query_account(None)
            assert len(outputs) == before
            assert calls[-1] == ("account", {})
            assert "ACCOUNT_MISMATCH" in caplog.text
        finally:
            await client._disconnect()

    # Keep the mock's override mapping shared so startup uses the valid account.
    replies["unused"] = None
    run_case(tmp_path, scenario, clock_facts=True, replies=replies)


def closed_sessions(op, params, default):
    if op == "symbol_sessions":
        return dict(default, trade=[[]] * 7, quote=[[]] * 7)
    return default


def test_closed_market_rejects_with_submitted_first_and_never_reaches_the_broker(tmp_path):
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            await client._submit_order(buy(orders, "C01"))
            names = [name for name, _ in outputs]
            assert names[-2:] == ["generate_order_submitted", "generate_order_rejected"]
            reason = outputs[-1][1][1]
            assert reason.startswith("MARKET_CLOSED")
            assert outputs[-1][1][3] is False
            assert not any(op == "send" for op, _ in calls)
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True, broker=closed_sessions)


def test_unreadable_session_report_never_blocks_the_order(tmp_path):
    def unavailable(op, params, default):
        if op == "symbol_sessions":
            return "SILENT"
        return default

    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            await client._submit_order(buy(orders, "C01"))
            assert [name for name, _ in outputs][-1] == "generate_order_filled"
            assert sum(op == "send" for op, _ in calls) == 1
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True, broker=unavailable)


def test_an_order_filled_without_a_placed_announcement_is_accepted_before_its_fill(tmp_path):
    """Nautilus needs OrderAccepted ahead of OrderFilled; an immediate market fill is accepted from the outcome."""
    async def scenario(config, calls):
        client, orders = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            await client._submit_order(buy(orders, "C01"))
            names = [name for name, _ in outputs]
            assert names.index("generate_order_submitted") < names.index("generate_order_accepted") \
                < names.index("generate_order_filled")
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True)


def _fast_refresh(monkeypatch, seconds=0.05, grace=0.3):
    from tl_store.mt5 import native_execution
    monkeypatch.setattr(native_execution, "ACCOUNT_REFRESH_SECONDS", seconds)
    monkeypatch.setattr(native_execution, "ACCOUNT_FAILURE_GRACE_SECONDS", grace)


def test_connected_client_rereads_the_account_without_any_fill(tmp_path, monkeypatch):
    _fast_refresh(monkeypatch)

    async def scenario(config, calls):
        client, _ = native_client(config)
        outputs = observe_native_outputs(client)
        try:
            await client._connect()
            before = sum(op == "account" for op, _ in calls)
            states = sum(name == "generate_account_state" for name, _ in outputs)
            await asyncio.sleep(0.4)
            assert sum(op == "account" for op, _ in calls) - before >= 3
            assert sum(name == "generate_account_state" for name, _ in outputs) - states >= 3
        finally:
            await client._disconnect()
        assert client._account_refresh_task is None
    run_case(tmp_path, scenario, clock_facts=True)


def test_transient_account_read_failures_keep_the_state_and_retry(tmp_path, monkeypatch):
    _fast_refresh(monkeypatch, grace=5)
    silent = {"on": False}

    def broker(op, params, default):
        return "SILENT" if op == "account" and silent["on"] else default

    async def scenario(config, calls):
        client, _ = native_client(config)
        outputs = observe_native_outputs(client)
        lost = []
        client.on_stream_loss = lambda: lost.append(1)
        try:
            await client._connect()
            silent["on"] = True
            await asyncio.sleep(0.6)  # reads time out (0.3 s) but stay within the grace
            assert not lost
            silent["on"] = False
            states = sum(name == "generate_account_state" for name, _ in outputs)
            await asyncio.sleep(0.8)
            assert sum(name == "generate_account_state" for name, _ in outputs) > states
            assert not lost
        finally:
            await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True, broker=broker)


def test_persistent_failure_or_identity_change_is_reported_as_lost(tmp_path, monkeypatch):
    _fast_refresh(monkeypatch, grace=0.2)
    mode = {"v": None}

    def broker(op, params, default):
        if op == "account" and mode["v"] == "silent":
            return "SILENT"
        if op == "account" and mode["v"] == "other":
            return dict(default, login=99)
        return default

    async def scenario(config, calls):
        for failure, expected_by in (("other", 0.3), ("silent", 2.5)):
            client, _ = native_client(config)
            observe_native_outputs(client)
            lost = []
            client.on_stream_loss = lambda: lost.append(1)
            mode["v"] = None
            try:
                await client._connect()
                mode["v"] = failure
                await asyncio.sleep(expected_by)
                assert lost == [1], failure  # once, and the loop has ended
                assert client._account_refresh_task.done()
            finally:
                mode["v"] = None
                await client._disconnect()
    run_case(tmp_path, scenario, clock_facts=True, broker=broker)
