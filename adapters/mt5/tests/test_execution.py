import asyncio
import json
import time
from decimal import Decimal

import pytest
from websockets.asyncio.server import serve

from test_gateway import PROFILE, TOKEN
from tl_store.mt5.execution import MT5ExecutionConfig, MT5MarketExecution, MT5PreSendError
from tl_store.mt5.gateway import GatewayProfile, MT5GatewayError


FIXTURE_STAMP_MS = time.time_ns() // 1_000_000


CONTRACT = dict(name="BTCUSD", digits=2, trade_tick_size="0.01", trade_contract_size="1",
                volume_step="0.01", volume_min="0.01", volume_max="10",
                currency_base="BTC", currency_profit="USD", trade_calc_mode=2,
                filling_mode=2, trade_exemode=2, order_mode=1)
ORDER = dict(ticket=77, symbol="BTCUSD", type=0, state=4, volume_initial="0.02",
             volume_current="0", time_setup_msc=1000, time_done_msc=1001, position_id=999, magic=123)
DEAL = dict(ticket=78, order=77, symbol="BTCUSD", type=0, entry=0, position_id=999, magic=123,
            volume="0.02", price="61000.00", commission="-0.10", fee="0", time_msc=1001)


OPEN_SESSIONS = dict(symbol="BTCUSD", trade_mode=4, server_offset_s=0, quote=[[[0, 86400]]] * 7,
                     trade=[[[0, 86400]]] * 7, gateway_received_ns=1)


def run_case(tmp_path, scenario, *, positions=(), replies=None, margin=2, gap_after_send=False, emit_quotes=False, clock_facts=False, close_history=False, uncalibrated_history=False, transactions=(), broker=None):
    replies = replies or {}
    calls = []
    broker_offset = 10_800_000 if clock_facts else 0
    native_stamp = FIXTURE_STAMP_MS if clock_facts else 1001
    start_utc = time.time_ns() // 1_000_000 - (60_000 if uncalibrated_history else 1_000)
    first = dict(ORDER, type_filling=1, comment="C01",
                 time_setup_msc=start_utc + broker_offset, time_done_msc=start_utc + broker_offset + 1)
    end_utc = start_utc + 100
    last = dict(first, ticket=88, comment="C02", type=1,
                time_setup_msc=end_utc + broker_offset, time_done_msc=end_utc + broker_offset + 1)
    first_deal = dict(DEAL, time_msc=first["time_done_msc"])
    last_deal = dict(DEAL, ticket=89, order=88, entry=1, type=1, time_msc=last["time_done_msc"])

    async def handler(socket):
        async for raw in socket:
            req = json.loads(raw)
            op, params = req["op"], req["params"]
            calls.append((op, params))
            data = {
                "hello": dict(connected=True, account_login=PROFILE.login, account_server=PROFILE.server,
                              protocol_version=1, session="gateway-1", read_only=False, trade_allowed=True),
                "account": dict(login=PROFILE.login, server=PROFILE.server, trade_mode=0,
                                margin_mode=margin, currency="USD", trade_allowed=True, equity="100.00",
                                margin="0", margin_free="100.00"),
                "symbols": [CONTRACT],
                "symbol_sessions": dict(OPEN_SESSIONS),
                "subscribe": dict(symbols=["BTCUSD"], execution=True, active_ea_symbols=["BTCUSD"]),
                "orders": [],
                "send": dict(retcode=10009, order=77, deal=78),
                "history_orders": [dict(ORDER, time_setup_msc=native_stamp + broker_offset - 1, time_done_msc=native_stamp + broker_offset)],
                "deals": [dict(DEAL, time_msc=native_stamp + broker_offset)],
            }.get(op)
            if op == "positions":
                data = list(positions) if params else []
            if op in replies:
                data = replies[op]
            if op in {"history_orders", "deals"}:
                if "start" in params:
                    data = ([last] if op == "history_orders" else [last_deal]) if close_history else []
                if "position" in params and close_history:
                    data = [first, last] if op == "history_orders" else [first_deal, last_deal]
            if broker is not None:
                data = broker(op, params, data)
            if op == "send":
                for transaction in transactions:
                    await socket.send(json.dumps(dict(event="transaction", **transaction)))
            if op == "send" and gap_after_send:
                await socket.send(json.dumps({"event": "gap", "symbol": "BTCUSD"}))
            if data == "SILENT":
                continue
            if data is None:
                await socket.wait_closed()
            else:
                await socket.send(json.dumps({"id": req["id"], "ok": True, "data": data}))
            if op == "subscribe" and clock_facts:
                for delay in (2, 1):
                    received = time.time_ns() - (5000 if close_history else 0) * 1_000_000 - delay * 1_000_000
                    await socket.send(json.dumps({
                        "event": "quote", "symbol": "BTCUSD", "decision_ready": True,
                        "gateway_received_ns": received,
                        "time_msc": received // 1_000_000 + broker_offset,
                    }))
            if op == "positions" and not params and emit_quotes:
                for tick in range(1100):
                    await socket.send(json.dumps({"event": "quote", "symbol": "BTCUSD", "seq": tick}))
                    if tick % 100 == 0:
                        await asyncio.sleep(.002)

    async def main():
        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            profile = GatewayProfile(f"ws://127.0.0.1:{port}", PROFILE.login, PROFILE.server,
                                     PROFILE.demo, PROFILE.symbols)
            config = MT5ExecutionConfig(profile, TOKEN, 2, 123, "USD", tmp_path/"intent.sqlite",
                                        timeout=.3, confirmation_timeout=.16)
            await scenario(config, calls)

    asyncio.run(main())


@pytest.mark.parametrize("cancel_reply", [{"retcode": 10009, "order": 77, "deal": 0}, None])
def test_active_cancel_uses_exact_pending_ticket_and_never_replays(tmp_path, cancel_reply):
    working = asyncio.Event()
    canceled = False

    def broker(op, params, default):
        nonlocal canceled
        if op == "send":
            if params["request"]["action"] == 1:
                return dict(retcode=10008, order=77, deal=0)
            canceled = True
            return cancel_reply
        if op == "orders" and params == {"ticket": 77}:
            return [dict(ORDER, state=1, comment="C01")]
        if op == "history_orders" and "ticket" in params:
            working.set()
            return [dict(ORDER, state=2, volume_current="0.02")] if canceled else []
        if op == "deals":
            return []
        return default

    async def scenario(config, calls):
        async with MT5MarketExecution(config) as execution:
            order = asyncio.create_task(execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01"))
            await asyncio.wait_for(working.wait(), 1)
            try:
                with pytest.raises(ValueError, match="pending"):
                    await execution.cancel("BTCUSD", "C01", 78)
                if cancel_reply is None:
                    with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                        await execution.cancel("BTCUSD", "C01", 77)
                    with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                        await order
                else:
                    await execution.cancel("BTCUSD", "C01", 77)
                    assert (await order).status == "CANCELED"
            finally:
                if not order.done():
                    order.cancel()
                    await asyncio.gather(order, return_exceptions=True)
            sends = [params for op, params in calls if op == "send"]
            assert len(sends) == 2
            assert sends[1] == {
                "request_key": "mt5-cancel:53092700:123:C01:77",
                "request": dict(action=8, symbol="BTCUSD", order=77, magic=123, comment="C01"),
            }
        if cancel_reply is None:
            with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                async with MT5MarketExecution(config):
                    pytest.fail("ambiguous cancel must keep original intent latched")

    run_case(tmp_path, scenario, broker=broker)


def test_active_cancel_refuses_foreign_live_ticket_and_preserves_fill(tmp_path):
    working = asyncio.Event()
    allow_fill = False

    def broker(op, params, default):
        if op == "send":
            return dict(retcode=10008, order=77, deal=0)
        if op == "orders" and params == {"ticket": 77}:
            return [dict(ORDER, state=1, comment="C01", magic=888)]
        if op == "history_orders" and "ticket" in params:
            working.set()
            return default if allow_fill else []
        return default

    async def scenario(config, calls):
        nonlocal allow_fill
        async with MT5MarketExecution(config) as execution:
            order = asyncio.create_task(execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01"))
            try:
                await asyncio.wait_for(working.wait(), 1)
                with pytest.raises(ValueError, match="native working order"):
                    await execution.cancel("BTCUSD", "C01", 77)
                allow_fill = True
                assert (await order).status == "FILLED"
            finally:
                if not order.done():
                    order.cancel()
                    await asyncio.gather(order, return_exceptions=True)
            assert [params["request"]["action"] for op, params in calls if op == "send"] == [1]

    run_case(tmp_path, scenario, broker=broker)


def test_market_open_has_exact_native_facts(tmp_path):
    async def scenario(config, calls):
        async with MT5MarketExecution(config) as execution:
            result = await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
            send = next(params for op, params in calls if op == "send")
            assert send == {"request_key": "mt5:53092700:123:C01",
                            "request": dict(action=1, symbol="BTCUSD", type=0, volume="0.02",
                                            type_filling=1, type_time=0, magic=123, deviation=0, comment="C01")}
            assert result.status == "FILLED"
            assert result.order_id == 77
            assert result.fills[0].quantity == Decimal("0.02")
            assert result.fills[0].trade_id == 78
    run_case(tmp_path, scenario)


@pytest.mark.parametrize("provenance,retcode,expected", [
    ("native", 10008, True), ("native", 10009, True), ("native", 10010, True),
    ("journal", 10009, False), (None, 10009, False), ("native", 10006, False),
])
def test_submit_response_observation_precedes_history_and_rejects_replays(tmp_path, provenance, retcode, expected):
    async def scenario(config, calls):
        observed = []

        def observe(proof, *, observed_mono_ns, observed_ts_ns):
            assert not any(op in {"history_orders", "deals"} for op, _ in calls)
            assert observed_mono_ns > 0 and observed_ts_ns > 0
            observed.append(proof)

        async with MT5MarketExecution(config) as execution:
            calls.clear()
            result = await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01",
                                            on_submit_response=observe)
            assert result.status == ("REJECTED" if retcode == 10006 else "FILLED")
        assert bool(observed) is expected
        assert next(params for op, params in calls if op == "send")["with_receipt_provenance"] is True
        if expected:
            assert observed == [dict(client_order_id="C01", symbol="BTCUSD", venue_order_id=77,
                                     deal_id=78, retcode=retcode)]

    reply = dict(retcode=retcode, order=77 if retcode != 10006 else 0,
                 deal=78 if retcode != 10006 else 0)
    if provenance is not None:
        reply["receipt_provenance"] = provenance
    run_case(tmp_path, scenario, replies={"send": reply})


def test_close_uses_current_ticket_and_refuses_foreign_or_oversize_orders(tmp_path):
    positions = [dict(identifier=999, ticket=4321, symbol="BTCUSD", type=0,
                      volume="0.02", magic=123),
                 dict(identifier=1000, ticket=4322, symbol="BTCUSD", type=0,
                      volume="1", magic=888)]
    async def scenario(config, calls):
        async with MT5MarketExecution(config) as execution:
            with pytest.raises(ValueError, match="quantity"):
                await execution.submit("BTCUSD", "SELL", Decimal("0.03"), "IOC", "C02", position_id=999)
            with pytest.raises(ValueError, match="ownership"):
                await execution.submit("BTCUSD", "SELL", Decimal("0.02"), "IOC", "C03", position_id=1000)
            assert not any(op == "send" for op, _ in calls)
            result = await execution.submit("BTCUSD", "SELL", Decimal("0.02"), "IOC", "C04", position_id=999)
            assert result.fills[0].position_id == 999
            send = next(params for op, params in calls if op == "send")
            assert send["request"]["position"] == 4321
            assert send["request"]["type"] == 1
    run_case(tmp_path, scenario, positions=positions,
             replies={"history_orders": [dict(ORDER, type=1)], "deals": [dict(DEAL, type=1, entry=1)]})


def test_positions_timeout_before_send_is_a_clean_pre_send_failure_and_next_order_works(tmp_path):
    positions = [dict(identifier=999, ticket=4321, symbol="BTCUSD", type=0, volume="0.02", magic=123)]
    queries = 0

    def broker(op, params, data):
        nonlocal queries
        if op == "positions" and params:
            queries += 1
            return "SILENT" if queries <= 3 else data
        return data

    async def scenario(config, calls):
        async with MT5MarketExecution(config) as execution:
            with pytest.raises(MT5PreSendError, match="UNAVAILABLE"):
                await execution.submit("BTCUSD", "SELL", Decimal("0.02"), "IOC", "C02", position_id=999)
            assert queries == 3
            assert not any(op == "send" for op, _ in calls)
            assert execution._db.execute("SELECT COUNT(*) FROM market_intents").fetchone()[0] == 0
            result = await execution.submit("BTCUSD", "SELL", Decimal("0.02"), "IOC", "C03", position_id=999)
            assert result.fills[0].position_id == 999
    run_case(tmp_path, scenario, positions=positions, broker=broker,
             replies={"history_orders": [dict(ORDER, type=1)], "deals": [dict(DEAL, type=1, entry=1)]})


def test_positions_query_recovers_on_retry(tmp_path):
    positions = [dict(identifier=999, ticket=4321, symbol="BTCUSD", type=0, volume="0.02", magic=123)]
    queries = 0

    def broker(op, params, data):
        nonlocal queries
        if op == "positions" and params:
            queries += 1
            return "SILENT" if queries == 1 else data
        return data

    async def scenario(config, calls):
        async with MT5MarketExecution(config) as execution:
            result = await execution.submit("BTCUSD", "SELL", Decimal("0.02"), "IOC", "C02", position_id=999)
            assert result.fills[0].position_id == 999 and queries == 2
    run_case(tmp_path, scenario, positions=positions, broker=broker,
             replies={"history_orders": [dict(ORDER, type=1)], "deals": [dict(DEAL, type=1, entry=1)]})


@pytest.mark.parametrize("replies", [{"send": None}, {"deals": []}, {"send": {"retcode": 10012}}])
def test_ambiguous_submission_blocks_replay_and_fresh_ids_after_restart(tmp_path, replies):
    async def scenario(config, calls):
        import sqlite3

        pending_on_loss = []

        def on_stream_loss():
            with sqlite3.connect(config.intent_path) as db:
                pending_on_loss.append(db.execute("SELECT pending FROM market_intents").fetchall())

        async with MT5MarketExecution(config) as execution:
            execution.gateway.watch_stream_loss(on_stream_loss)
            with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
            assert pending_on_loss == [[(1,)]]
            with pytest.raises(MT5GatewayError, match="DISCONNECTED"):
                await execution.gateway.request("account")
            with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C02")
        with sqlite3.connect(config.intent_path) as db:
            assert db.execute("SELECT pending FROM market_intents").fetchall() == [(1,)]
        with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
            async with MT5MarketExecution(config):
                pytest.fail("unknown intent must prevent reconnect from arming execution")
        assert sum(op == "send" for op, _ in calls) == 1
    run_case(tmp_path, scenario, replies=replies)


def test_wrong_margin_mode_never_arms_execution(tmp_path):
    async def scenario(config, calls):
        with pytest.raises(MT5GatewayError, match="ACCOUNT_MISMATCH"):
            async with MT5MarketExecution(config):
                pytest.fail("incorrect margin mode became active")
        assert not any(op in {"send", "subscribe"} for op, _ in calls)
    run_case(tmp_path, scenario, margin=0)


def test_terminal_ioc_partial_facts_preserve_execution_then_cancellation(tmp_path):
    partial = dict(ORDER, state=2, volume_current="0.01")
    deal = dict(DEAL, volume="0.01")

    async def scenario(config, _calls):
        async with MT5MarketExecution(config) as execution:
            result = await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
            assert result.status == "CANCELED"
            assert result.fills[0].quantity == Decimal("0.01")
            with pytest.raises(ValueError, match="Duplicate"):
                await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
    run_case(tmp_path, scenario, replies={"history_orders": [partial], "deals": [deal]})


def test_duplicate_after_restart_never_reaches_broker(tmp_path):
    async def scenario(config, calls):
        async with MT5MarketExecution(config) as execution:
            await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
        async with MT5MarketExecution(config) as execution:
            with pytest.raises(ValueError, match="Duplicate"):
                await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
        assert sum(op == "send" for op, _ in calls) == 1
    run_case(tmp_path, scenario)


def test_active_mt5_positions_prevent_auto_arming(tmp_path):
    async def scenario(config, calls):
        with pytest.raises(MT5GatewayError, match="NOT_FLAT"):
            async with MT5MarketExecution(config):
                pytest.fail("execution became active with an existing position")
        assert not any(op == "send" for op, _ in calls)
    run_case(tmp_path, scenario, replies={"positions": [{"ticket": 9}]})


def test_stream_gap_during_send_never_publishes_a_terminal_outcome(tmp_path):
    async def scenario(config, calls):
        async with MT5MarketExecution(config) as execution:
            with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
                await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
        with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
            async with MT5MarketExecution(config):
                pytest.fail("gap must leave the ambiguous trade latched")
        assert sum(op == "send" for op, _ in calls) == 1
    run_case(tmp_path, scenario, gap_after_send=True)


def test_local_submission_receipt_follows_durable_reservation_and_precedes_wire_send(tmp_path):
    async def scenario(config, calls):
        import sqlite3

        def on_submitted():
            assert not any(op == "send" for op, _ in calls)
            with sqlite3.connect(config.intent_path) as db:
                assert db.execute("SELECT pending FROM market_intents").fetchall() == [(1,)]

        async with MT5MarketExecution(config) as execution:
            result = await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01",
                                            on_submitted=on_submitted)
            assert result.status == "FILLED"
    run_case(tmp_path, scenario)


def test_execution_drains_sustained_quote_notifications(tmp_path):
    async def scenario(config, _calls):
        async with MT5MarketExecution(config) as execution:
            await asyncio.sleep(.12)
            result = await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
            assert result.status == "FILLED"
    run_case(tmp_path, scenario, emit_quotes=True)


def test_restart_recovers_client_identity_by_confirmed_ticket_even_if_broker_rewrites_comment(tmp_path):
    from nautilus_trader.model import ClientOrderId

    async def scenario(config, _calls):
        async with MT5MarketExecution(config) as execution:
            await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
        async with MT5MarketExecution(config) as execution:
            assert execution.report_client_order_id(dict(ORDER, comment="venue replaced it")) == ClientOrderId("C01")
            assert execution.report_client_order_id(dict(ORDER, ticket=4242, comment="C01")) is None
            assert execution.report_client_order_id(dict(ORDER, magic=4242)) is None
    run_case(tmp_path, scenario)


def test_reconnect_can_normalize_an_exact_prior_broker_record_from_durable_evidence(tmp_path):
    from tl_store.mt5.broker_clock import MT5BrokerClock

    async def scenario(config, _calls):
        async with MT5MarketExecution(config, broker_clock=MT5BrokerClock()) as execution:
            await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
        async with MT5MarketExecution(config, broker_clock=MT5BrokerClock()) as execution:
            raw_msc = FIXTURE_STAMP_MS + 10_800_000
            assert execution.report_source_time(raw_msc * 1_000_000, "deal", 78, "time_msc") == FIXTURE_STAMP_MS * 1_000_000
            assert execution.report_source_time(raw_msc * 1_000_000, "order", 77, "time_done_msc") == FIXTURE_STAMP_MS * 1_000_000
            with pytest.raises(MT5GatewayError, match="Historical MT5 time predates"):
                execution.report_source_time(raw_msc * 1_000_000, "deal", 999, "time_msc")
            with pytest.raises(MT5GatewayError, match="CLOCK_CONFLICT"):
                execution.report_source_time((raw_msc + 1) * 1_000_000, "deal", 78, "time_msc")
    run_case(tmp_path, scenario, clock_facts=True)


def test_recovery_requires_bound_unchanged_owned_inventory(tmp_path):
    from dataclasses import replace
    replies = {"orders": []}
    pos = dict(identifier=999, ticket=999, type=0, symbol="BTCUSD", magic=123,
               volume="0.02", time_update_msc=1001)

    async def scenario(config, calls):
        async with MT5MarketExecution(config) as session:
            await session.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
        replies["positions"] = [pos]
        recovery = replace(config, recover_owned_position=True)
        async with MT5MarketExecution(recovery) as session:
            assert session.recovered_position == ("BTCUSD", 999, 0, Decimal("0.02"))
        for invalid in ([dict(pos, magic=456)], [dict(pos, volume="0.01")], [pos, pos]):
            replies["positions"] = invalid
            with pytest.raises(MT5GatewayError):
                async with MT5MarketExecution(recovery):
                    pytest.fail("unproven inventory")
        replies["positions"] = [pos]
        replies["history_orders"] = [dict(ORDER, ticket=555)]
        with pytest.raises(MT5GatewayError):
            async with MT5MarketExecution(recovery):
                pytest.fail("unbound history")
        assert sum(op == "send" for op, _ in calls) == 1

    run_case(tmp_path, scenario, replies=replies)


def test_empty_terminal_history_for_open_position_is_history_unavailable_not_unproven(tmp_path):
    from dataclasses import replace
    replies = {"orders": []}
    pos = dict(identifier=999, ticket=999, type=0, symbol="BTCUSD", magic=123,
               volume="0.02", time_update_msc=1001)

    async def scenario(config, calls):
        async with MT5MarketExecution(config) as session:
            await session.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", "C01")
        replies["positions"] = [pos]
        recovery = replace(config, recover_owned_position=True)
        for empty in ("history_orders", "deals"):
            replies.pop("history_orders", None)
            replies.pop("deals", None)
            replies[empty] = []
            with pytest.raises(MT5GatewayError) as caught:
                async with MT5MarketExecution(recovery):
                    pytest.fail("history missing must never admit the position")
            assert caught.value.code == "HISTORY_UNAVAILABLE"
        # contradicting history is still the strict, unchanged verdict
        replies.pop("deals", None)
        replies["history_orders"] = [dict(ORDER, ticket=555)]
        with pytest.raises(MT5GatewayError) as caught:
            async with MT5MarketExecution(recovery):
                pytest.fail("unbound history")
        assert caught.value.code == "UNPROVEN_POSITION"

    run_case(tmp_path, scenario, replies=replies)
