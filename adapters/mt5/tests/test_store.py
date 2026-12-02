import asyncio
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
    assert not list(tmp_path.iterdir())


def test_existing_public_entrypoint_stays_ctrader_only():
    pyproject = Path(__file__).resolve().parents[3] / "pyproject.toml"
    with pyproject.open("rb") as manifest:
        entries = tomllib.load(manifest)["project"]["entry-points"]["tradelearn.store_adapters"]
    assert entries == {"ctrader": "tl_store.ctrader:build_adapter"}


def test_installed_tradelearn_api2_wires_exact_candidate_feed(tmp_path, monkeypatch):
    pytest.importorskip("tradelearn_runtime")
    from tradelearn import engine as bt
    from tradelearn_runtime import NautilusStore, _adapters

    assert NautilusStore._tradelearn_store_adapter_api == 2
    assert NautilusStore._tradelearn_store_interface == 1
    resolve = _adapters.resolve

    def resolve_candidate(name):
        if name == "mt5":
            return build_adapter
        return resolve(name)

    # Keep the installed entry point unchanged. This proves assembly using its public interface.
    monkeypatch.setattr(_adapters, "resolve", resolve_candidate)
    store = NautilusStore(MT5StoreConfig(**configure(tmp_path)), adapter="mt5")
    engine = bt.Cerebro()
    engine.setbroker(store.getbroker())
    feed = store.getdata(dataname="BTCUSD", timeframe=bt.TimeFrame.Seconds, compression=1, price="mid")
    engine.adddata(feed)
    assert str(feed.bar_type) == "BTCUSD.MT5-1-SECOND-MID-INTERNAL"
    assert store.account_id == "MT5-53092700"
    assert not list(tmp_path.iterdir())
