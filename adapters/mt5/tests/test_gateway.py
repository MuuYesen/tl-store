import asyncio
import json

import pytest
from websockets.asyncio.server import serve

from tl_store.mt5.gateway import GatewayProfile, MT5Gateway, MT5GatewayError, ServerBinding


TOKEN = "test-bearer-not-a-real-credential"
PROFILE = GatewayProfile("ws://127.0.0.1:18421", 53092700, "ICMarketsSC-Demo", True, ("BTCUSD",))


def run_gateway_test(handler, scenario):
    async def test():
        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            profile = GatewayProfile(f"ws://127.0.0.1:{port}", PROFILE.login, PROFILE.server,
                                     PROFILE.demo, PROFILE.symbols)
            await scenario(profile)
    asyncio.run(test())


async def respond(ws, data):
    request = json.loads(await ws.recv())
    await ws.send(json.dumps({"id": request["id"], "ok": True, "data": data}))
    return request


def test_read_only_gateway_checks_identity_and_keeps_quote_order():
    async def handler(ws):
        assert ws.request.headers["Authorization"] == f"Bearer {TOKEN}"
        request = await respond(ws, {"connected": True, "account_login": PROFILE.login,
                                     "account_server": PROFILE.server, "protocol_version": 1,
                                     "session": "gateway-1", "read_only": True})
        assert request["op"] == "hello"
        await respond(ws, {"login": PROFILE.login, "server": PROFILE.server, "trade_mode": 0})
        await respond(ws, [{"name": "BTCUSD", "digits": 2}])
        event = {"event": "quote", "symbol": "BTCUSD", "bid": "10", "ask": "11", "time_msc": 17}
        await ws.send(json.dumps(event))
        request = await respond(ws, {"symbols": ["BTCUSD"], "execution": False,
                                     "active_ea_symbols": ["BTCUSD"]})
        assert request["op"] == "subscribe"
        await ws.wait_closed()

    async def scenario(profile):
        async with MT5Gateway(profile, TOKEN, readonly=True) as gateway:
            assert gateway.instruments["BTCUSD"]["digits"] == 2
            await gateway.subscribe("BTCUSD")
            assert (await gateway.next_event())["bid"] == "10"
            with pytest.raises(ValueError, match="read-only"):
                await gateway.request("send")

    run_gateway_test(handler, scenario)


def test_rejects_live_account_for_demo_profile():
    async def handler(ws):
        await respond(ws, {"connected": True, "account_login": PROFILE.login,
                           "account_server": PROFILE.server, "protocol_version": 1,
                           "session": "gateway-1", "read_only": True})
        await respond(ws, {"login": PROFILE.login, "server": PROFILE.server, "trade_mode": 2})

    async def scenario(profile):
        with pytest.raises(MT5GatewayError, match="account mode"):
            async with MT5Gateway(profile, TOKEN, readonly=True):
                pytest.fail("live account became active")
    run_gateway_test(handler, scenario)


@pytest.mark.parametrize("currency", ["USD", "EUR"])
def test_readonly_lease_validates_currency_and_closes_the_session(currency):
    async def handler(ws):
        await respond(ws, {"connected": True, "account_login": PROFILE.login,
                           "account_server": PROFILE.server, "protocol_version": 1,
                           "session": "gateway-1", "read_only": True})
        account = {"login": PROFILE.login, "server": PROFILE.server, "trade_mode": 0,
                   "currency": currency}
        await respond(ws, account)
        await respond(ws, [{"name": "BTCUSD", "digits": 2}])
        if currency == "USD":
            assert (await respond(ws, account))["op"] == "account"
        await ws.wait_closed()
        closed.set()

    async def scenario(profile):
        from tl_store.mt5.market_data import MT5DataConfig
        from tl_store.mt5.readonly import MT5ReadOnlyMarketLease

        lease = MT5ReadOnlyMarketLease(MT5DataConfig(profile, TOKEN), expected_currency="USD")
        if currency == "USD":
            async with lease as broker:
                assert (await broker.account())["currency"] == "USD"
                assert broker.instrument("BTCUSD")["digits"] == 2
                with pytest.raises(ValueError, match="outside"):
                    broker.instrument("XAUUSD")
                with pytest.raises(ValueError, match="read-only"):
                    await broker.gateway.request("send")
        else:
            with pytest.raises(MT5GatewayError, match="ACCOUNT_MISMATCH"):
                async with lease:
                    pytest.fail("unexpected currency became active")
        await asyncio.wait_for(closed.wait(), timeout=2)

    closed = asyncio.Event()
    run_gateway_test(handler, scenario)


def test_hello_adopts_account_server_and_requires_both_paths_to_agree():
    binding = ServerBinding()

    async def handler(ws, server_name):
        await respond(ws, {"connected": True, "account_login": PROFILE.login,
                           "account_server": server_name, "protocol_version": 1,
                           "session": "gateway-1", "read_only": True})
        await respond(ws, {"login": PROFILE.login, "server": server_name, "trade_mode": 0})
        await respond(ws, [{"name": "BTCUSD", "digits": 2}])
        await ws.wait_closed()

    async def run():
        async with serve(lambda ws: handler(ws, "Broker-A"), "127.0.0.1", 0) as first:
            port = first.sockets[0].getsockname()[1]
            profile = GatewayProfile(f"ws://127.0.0.1:{port}", PROFILE.login, "", True, ("BTCUSD",),
                                     discover_server=True, server_binding=binding)
            async with MT5Gateway(profile, TOKEN, readonly=True) as gateway:
                assert gateway.server == "Broker-A" and binding.value == "Broker-A"
        async with serve(lambda ws: handler(ws, "Broker-B"), "127.0.0.1", 0) as second:
            port = second.sockets[0].getsockname()[1]
            profile = GatewayProfile(f"ws://127.0.0.1:{port}", PROFILE.login, "", True, ("BTCUSD",),
                                     discover_server=True, server_binding=binding)
            with pytest.raises(MT5GatewayError, match="servers differ"):
                async with MT5Gateway(profile, TOKEN, readonly=True):
                    pytest.fail("mismatched servers became active")

    asyncio.run(run())


def test_plain_websockets_require_private_transport():
    with pytest.raises(ValueError, match="private"):
        GatewayProfile("ws://public.example.org:18812", 7, "Broker-Demo", True, ("BTCUSD",))
    with pytest.raises(ValueError, match="private"):
        GatewayProfile("ws://user:pass@127.0.0.1:18812", 7, "Broker-Demo", True, ("BTCUSD",))


@pytest.mark.parametrize("failure", ["timeout", "cancel", "unknown_reply", "account_changed", "bad_reply", "close"])
def test_active_execution_session_retirement_reports_continuity_loss_once(failure):
    async def scenario(profile):
        calls = []
        async with MT5Gateway(profile, TOKEN, readonly=False, timeout=.12) as gateway:
            gateway.watch_stream_loss(lambda: calls.append("lost"))
            await gateway.subscribe("BTCUSD", execution=True)
            if failure == "close":
                await gateway.close()
            elif failure == "cancel":
                pending = asyncio.create_task(gateway.request("send", {"request_key": "reconcile-first"}))
                await asyncio.wait_for(send_received.wait(), timeout=2)
                pending.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await pending
            else:
                code = {
                    "timeout": "OUTCOME_UNKNOWN",
                    "unknown_reply": "OUTCOME_UNKNOWN",
                    "account_changed": "ACCOUNT_CHANGED",
                    "bad_reply": "PROTOCOL_ERROR",
                }[failure]
                with pytest.raises(MT5GatewayError, match=code):
                    await gateway.request("send", {"request_key": "reconcile-first"})
            with pytest.raises(MT5GatewayError, match="DISCONNECTED"):
                await gateway.request("account")
        assert calls == ([] if failure == "close" else ["lost"])
        assert server_operations == ([] if failure == "close" else ["send"])

    async def handler(ws):
        await respond(ws, {"connected": True, "account_login": PROFILE.login,
                           "account_server": PROFILE.server, "protocol_version": 1,
                           "session": "gateway-1", "read_only": False, "trade_allowed": True})
        await respond(ws, {"login": PROFILE.login, "server": PROFILE.server, "trade_mode": 0})
        await respond(ws, [{"name": "BTCUSD"}])
        await respond(ws, {"symbols": ["BTCUSD"], "execution": True,
                           "active_ea_symbols": ["BTCUSD"]})
        if failure == "close":
            await ws.wait_closed()
            return
        request = json.loads(await ws.recv())
        server_operations.append(request["op"])
        send_received.set()
        errors = {"unknown_reply": "OUTCOME_UNKNOWN", "account_changed": "ACCOUNT_CHANGED",
                  "bad_reply": "malformed code"}
        if failure in errors:
            await ws.send(json.dumps({"id": request["id"], "ok": False, "error": {"code": errors[failure]}}))
        await ws.wait_closed()

    send_received = asyncio.Event()
    server_operations = []
    run_gateway_test(handler, scenario)

@pytest.mark.parametrize("readonly, explicit_gap", [(True, True), (False, True), (True, False)])
def test_active_strategy_stream_loss_notifies_once(readonly, explicit_gap):
    async def handler(ws):
        await respond(ws, {"connected": True, "account_login": PROFILE.login,
                           "account_server": PROFILE.server, "protocol_version": 1,
                           "session": "gateway-1", "read_only": readonly, "trade_allowed": True})
        await respond(ws, {"login": PROFILE.login, "server": PROFILE.server, "trade_mode": 0})
        await respond(ws, [{"name": "BTCUSD"}])
        await respond(ws, {"symbols": ["BTCUSD"], "execution": not readonly,
                           "active_ea_symbols": ["BTCUSD"]})
        if explicit_gap:
            await ws.send(json.dumps({"event": "gap", "symbol": "BTCUSD", "session": "old"}))
            await ws.wait_closed()
        else:
            await ws.close()

    async def scenario(profile):
        calls = []
        async with MT5Gateway(profile, TOKEN, readonly=readonly) as gateway:
            gateway.watch_stream_loss(lambda: calls.append("lost"))
            await gateway.subscribe("BTCUSD", execution=not readonly)
            with pytest.raises(MT5GatewayError, match="DISCONNECTED"):
                await gateway.next_event()
        assert calls == ["lost"]

    run_gateway_test(handler, scenario)


def test_read_only_depth_subscription_preserves_full_snapshot_and_gap():
    snapshot = {"event": "depth", "symbol": "BTCUSD", "session": "depth-1",
                "sequence": 1, "levels": [], "gateway_received_ns": 234}
    gap = {"event": "depth_gap", "symbol": "BTCUSD", "session": "depth-1",
           "gateway_received_ns": 345}

    async def handler(ws):
        await respond(ws, {"connected": True, "account_login": PROFILE.login,
                           "account_server": PROFILE.server, "protocol_version": 1,
                           "session": "gateway-1", "read_only": True})
        await respond(ws, {"login": PROFILE.login, "server": PROFILE.server, "trade_mode": 0})
        await respond(ws, [{"name": "BTCUSD", "ticks_bookdepth": 20}])
        request = await respond(ws, {"symbols": ["BTCUSD"], "depth": True})
        assert request["op"] == "subscribe_depth"
        assert request["params"] == {"symbols": ["BTCUSD"]}
        for event in (snapshot, gap):
            await ws.send(json.dumps(event))
        await ws.wait_closed()

    async def scenario(profile):
        async with MT5Gateway(profile, TOKEN) as gateway:
            await gateway.subscribe_depth("BTCUSD")
            assert await gateway.next_event() == snapshot
            assert await gateway.next_event() == gap

    run_gateway_test(handler, scenario)
