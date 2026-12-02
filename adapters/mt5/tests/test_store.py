import asyncio
from importlib.metadata import entry_points
import json
import sys
from dataclasses import replace
from pathlib import Path
import tomllib

import pytest
from nautilus_trader import model as m
from nautilus_trader.common import Cache, Clock, Environment, LoggerConfig
from nautilus_trader.config import DataClientConfig, ExecutionClientConfig
from nautilus_trader.live import LiveExecutionEngineConfig, LiveNode, LiveNodeConfig, SubmissionRecoveryPolicy

from tl_store.mt5.execution import MT5ExecutionConfig
from tl_store.mt5.gateway import GatewayProfile, MT5GatewayError
from tl_store.mt5.readonly import MT5ReadOnlyConfig
from tl_store.mt5.store import MT5StoreConfig, build_adapter


def configure(tmp_path, *, symbol="BTCUSD", reconciliation=True,
              recovery_policy=SubmissionRecoveryPolicy.RETAIN_UNRESOLVED):
    stream = GatewayProfile("ws://mt5-gateway:18813", 53092700, "ICMarketsSC-Demo", True, (symbol,))
    trading = replace(stream, endpoint="ws://mt5-gateway:18812")
    return dict(
        market_data=MT5ReadOnlyConfig(stream, "unrelated-read-only-bearer"),
        execution=MT5ExecutionConfig(trading, "unrelated-execution-bearer", 2, 123,
                                     "USD", tmp_path/"state"/"mt5-broker.sqlite"),
        node_config=LiveNodeConfig(
            trader_id=m.TraderId("IC-MT5-001"), environment=Environment.SANDBOX,
            logging=LoggerConfig(bypass_logging=True),
            exec_engine=LiveExecutionEngineConfig(reconciliation=reconciliation,
                                                  submission_recovery_policy=recovery_policy),
            data_clients={"MT5": DataClientConfig()}, exec_clients={"MT5": ExecutionClientConfig()},
        ),
        state_dir=tmp_path/"state",
    )


def test_api2_builds_btcusd_one_second_mid_feed_in_official_node_without_io(tmp_path):
    config = MT5StoreConfig(**configure(tmp_path))
    assembly = build_adapter(config)
    assert assembly["api_version"] == 2
    assert assembly["account_id"] == "MT5-53092700"
    feed = assembly["compile_feed"](dataname="BTCUSD", timeframe=3, compression=1, price="mid")
    assert str(feed) == "BTCUSD.MT5-1-SECOND-MID-INTERNAL"
    assembly["validate_feed"](feed)
    node = LiveNode.build("IC-MT5-ASSEMBLY", assembly["config"], data_factories=assembly["data_factories"],
                          exec_factories=assembly["exec_factories"])
    assert isinstance(node, LiveNode)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("change", ["same_endpoint", "same_token", "wrong_account", "wrong_symbol", "public_endpoint"])
def test_assembly_rejects_misrouted_collection_and_execution(tmp_path, change):
    options = configure(tmp_path)
    data = options["market_data"]
    broker = options["execution"]
    data = {
        "same_endpoint": replace(data, profile=replace(data.profile, endpoint=broker.profile.endpoint+"/")),
        "same_token": replace(data, token=broker.token),
        "wrong_account": replace(data, profile=replace(data.profile, login=7)),
        "wrong_symbol": replace(data, profile=replace(data.profile, symbols=("BTCUSD.a",))),
        "public_endpoint": replace(data, profile=replace(data.profile, endpoint="wss://public.example.test/ws")),
    }[change]
    options["market_data"] = data
    with pytest.raises(ValueError, match="MT5"):
        MT5StoreConfig(**options)


@pytest.mark.parametrize("reconciliation,recovery", [
    (False, SubmissionRecoveryPolicy.RETAIN_UNRESOLVED),
    (True, SubmissionRecoveryPolicy.RESOLVE_LOCALLY),
])
def test_unresolved_orders_require_native_fail_closed_reconciliation(tmp_path, reconciliation, recovery):
    with pytest.raises(ValueError, match="reconciliation"):
        MT5StoreConfig(**configure(tmp_path, reconciliation=reconciliation, recovery_policy=recovery))


def test_qualification_store_cannot_open_gateway_or_create_intent_state(tmp_path):
    assembly = build_adapter(MT5StoreConfig(**configure(tmp_path)))
    data = assembly["data_factories"]["MT5"].create(
        name="MT5", config=DataClientConfig(), cache=Cache(), clock=Clock.new_test())
    execution = assembly["exec_factories"]["MT5"].create(
        name="MT5", config=ExecutionClientConfig(), cache=Cache(), clock=Clock.new_test(),
        trader_id=m.TraderId("IC-MT5-001"))

    async def check():
        for client in (data, execution):
            with pytest.raises(MT5GatewayError, match="QUALIFICATION_ONLY"):
                await client._connect()

    asyncio.run(check())
    assert not (tmp_path / 'state').exists()


def test_manifest_declares_both_entrypoints():
    pyproject = Path(__file__).resolve().parents[3] / "pyproject.toml"
    with pyproject.open("rb") as manifest:
        entries = tomllib.load(manifest)["project"]["entry-points"]["tradelearn.store_adapters"]
    assert entries == {"ctrader": "tl_store.ctrader:build_adapter", "mt5": "tl_store.mt5:build_adapter"}


def test_installed_tradelearn_api2_wires_exact_candidate_feed(tmp_path, monkeypatch):
    pytest.importorskip("tradelearn_runtime")
    from tradelearn import engine as bt
    from tradelearn_runtime import NautilusStore, _adapters

    assert NautilusStore._tradelearn_store_adapter_api == 2
    assert NautilusStore._tradelearn_store_interface == 1
    if not entry_points(group="tradelearn.store_adapters", name="mt5"):
        # Source-only check supplies real package metadata without replacing the resolver.
        metadata = tmp_path / "fake-install" / "tl_store-0.2.1a9.dist-info"
        metadata.mkdir(parents=True)
        manifest = Path(__file__).resolve().parents[3] / "pyproject.toml"
        value = tomllib.loads(manifest.read_text())["project"]["entry-points"]["tradelearn.store_adapters"]["mt5"]
        (metadata / "entry_points.txt").write_text(f"[tradelearn.store_adapters]\nmt5 = {value}\n")
        monkeypatch.syspath_prepend(str(metadata.parent))
    monkeypatch.delitem(_adapters._factories, "mt5", raising=False)
    found, = entry_points(group="tradelearn.store_adapters", name="mt5")
    assert found.load().__module__ == "tl_store.mt5"
    store = NautilusStore(MT5StoreConfig(**configure(tmp_path)), adapter="mt5")
    engine = bt.Cerebro()
    engine.setbroker(store.getbroker())
    feed = store.getdata(dataname="BTCUSD", timeframe=bt.TimeFrame.Seconds, compression=1, price="mid")
    engine.adddata(feed)
    assert str(feed.bar_type) == "BTCUSD.MT5-1-SECOND-MID-INTERNAL"
    assert store.account_id == "MT5-53092700"
    assert not (tmp_path / 'state').exists()


def test_entrypoint_can_be_discovered_without_optional_websocket_dependency():
    import os
    import subprocess

    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2] / "ctrader/python")}
    result = subprocess.run(
        [sys.executable, "-S", "-c", "from tl_store.mt5 import build_adapter; import sys; assert callable(build_adapter); assert 'websockets' not in sys.modules"],
        env=env, text=True, capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("mismatch", [None, "role", "account", "server", "live", "currency"])
def test_explicit_demo_qualification_only_opens_bound_readonly_channel(tmp_path, monkeypatch, mismatch):
    from websockets.asyncio.server import serve
    from tl_store.mt5.market_data import MT5DataClient

    published = []
    # Bind the standalone factory hook to this test loop without activating the Store's
    # execution client. The official Node itself was already exercised by LiveNode.build.
    monkeypatch.setattr(MT5DataClient, "create_task", lambda self, coro, name: asyncio.create_task(coro, name=name))
    monkeypatch.setattr(MT5DataClient, "_handle_instrument", lambda self, instrument: published.append(instrument.id))
    requests = []
    info = dict(name="BTCUSD", digits=2, trade_tick_size=0.01, trade_contract_size=1, volume_min=.01,
                volume_max=20, volume_step=.01, currency_base="BTC", currency_profit="USD")

    async def gateway(ws):
        assert ws.request.headers["Authorization"] == "Bearer unrelated-read-only-bearer"
        async for message in ws:
            req = json.loads(message)
            op = req["op"]
            requests.append(op)
            expected_account = 53092701 if mismatch == "account" else 53092700
            expected_server = "ICMarketsSC-Live" if mismatch == "server" else "ICMarketsSC-Demo"
            result = {
                "hello": dict(connected=True, protocol_version=1, session="fake", read_only=mismatch != "role",
                              account_login=expected_account, account_server=expected_server),
                "account": dict(login=expected_account, server=expected_server, trade_mode=2 if mismatch == "live" else 0,
                                currency="EUR" if mismatch == "currency" else "USD"),
                "symbols": [info],
            }[op]
            await ws.send(json.dumps(dict(id=req["id"], ok=True, data=result)))

    async def run():
        async with serve(gateway, "127.0.0.1", 0) as server:
            options = configure(tmp_path)
            port = server.sockets[0].getsockname()[1]
            original = options["market_data"]
            options["market_data"] = replace(original, profile=replace(original.profile, endpoint=f"ws://127.0.0.1:{port}"))
            assembly = build_adapter(MT5StoreConfig(**options, allow_demo_read=True))
            data = assembly["data_factories"]["MT5"].create(
                name="MT5", config=DataClientConfig(), cache=Cache(), clock=Clock.new_test())
            execution = assembly["exec_factories"]["MT5"].create(
                name="MT5", config=ExecutionClientConfig(), cache=Cache(), clock=Clock.new_test(),
                trader_id=m.TraderId("IC-MT5-001"))
            with pytest.raises(MT5GatewayError, match="QUALIFICATION_ONLY"):
                await execution._connect()
            if mismatch:
                with pytest.raises(MT5GatewayError, match="ACCOUNT_MISMATCH|ROLE_MISMATCH"):
                    await data._connect()
            else:
                await data._connect()
                await data._disconnect()

    asyncio.run(run())
    assert [str(value) for value in published] == ([] if mismatch else ["BTCUSD.MT5"])
    expected_ops = {
        None: ["hello", "account", "symbols"], "role": ["hello"],
        "account": ["hello"], "server": ["hello"], "live": ["hello", "account"],
        "currency": ["hello", "account", "symbols"],
    }[mismatch]
    assert requests == expected_ops
    assert not (tmp_path / "state").exists()


def test_private_demo_read_config_has_no_inline_or_wider_network_credentials(tmp_path):
    from tl_store.mt5.readonly import load_demo_read_plan

    token = tmp_path.resolve() / "read-only.secret"
    token.write_text("test-readonly-token-abcdefgh\n")
    token.chmod(0o600)
    path = tmp_path.resolve() / "plan.json"
    plan = dict(schema_version=1, purpose="mt5-demo-read-only-qualification", endpoint="ws://mt5-gateway:18813",
                account=dict(login=53092700, server="ICMarketsSC-Demo", demo=True, currency="USD"),
                symbol="BTCUSD", token_file=str(token), quote_count=4, timeout_seconds=12)

    def load(value):
        path.write_text(json.dumps(value))
        path.chmod(0o600)
        return load_demo_read_plan(path)

    checked = load(plan)
    checked.require_account(login=53092700, server="ICMarketsSC-Demo", currency="USD", symbol="BTCUSD")
    with pytest.raises(ValueError, match="approved application"):
        checked.require_account(login=53092701, server="ICMarketsSC-Demo", currency="USD", symbol="BTCUSD")
    with pytest.raises(ValueError, match="private gateway"):
        load({**plan, "endpoint": "wss://public.example.test/"})
    with pytest.raises(ValueError, match="Exact MT5"):
        load({**plan, "secret": "inline"})
    token.chmod(0o644)
    with pytest.raises(ValueError, match="bounded private"):
        load(plan)


@pytest.mark.parametrize("read, execution", [(False, True), (True, 1), (True, "false")])
def test_execution_requires_explicit_demo_data_and_boolean(tmp_path, read, execution):
    with pytest.raises(ValueError, match="Demo execution"):
        MT5StoreConfig(**configure(tmp_path), allow_demo_read=read, allow_demo_execution=execution)


def test_store_demo_execution_uses_native_submit_and_reconciliation(tmp_path):
    from test_execution import run_case
    from test_native_execution import buy, observe_native_outputs
    from nautilus_trader.common import OrderFactory

    async def scenario(execution, calls):
        options = configure(tmp_path)
        options.update(execution=execution, state_dir=tmp_path)
        assembly = build_adapter(MT5StoreConfig(**options, allow_demo_read=True, allow_demo_execution=True))
        factory = assembly["exec_factories"]["MT5"]
        trader = m.TraderId("IC-MT5-001")
        clock = Clock.new_test()
        client = factory.create(name="MT5", config=ExecutionClientConfig(), cache=Cache(),
                                clock=clock, trader_id=trader)
        events = observe_native_outputs(client)
        try:
            await client._connect()
            orders = OrderFactory(trader, m.StrategyId("IC-MT5-001"), clock)
            await client._submit_order(buy(orders, "C01"))
            assert events[-1][0] == "generate_order_filled"
            assert sum(op == "send" for op, _ in calls) == 1
        finally:
            await client._disconnect()

    run_case(tmp_path, scenario, clock_facts=True)
