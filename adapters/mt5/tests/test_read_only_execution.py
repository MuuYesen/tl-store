import asyncio
from types import SimpleNamespace

import pytest
from nautilus_trader import model as m
from nautilus_trader.live import ExecutionClientConfig
from nautilus_trader.live.clients import ExecutionClient

from tl_store.mt5.gateway import GatewayProfile
from tl_store.mt5.native_execution import MT5ExecutionClientFactory, MT5ReadOnlyExecutionConfig


@pytest.mark.parametrize(
    "operation",
    ("_submit_order", "_submit_order_list", "_modify_order", "_batch_modify_orders",
     "_cancel_order", "_batch_cancel_orders", "_cancel_all_orders"),
)
def test_read_only_factory_denies_all_order_commands_before_transport(operation):
    options = MT5ReadOnlyExecutionConfig(
        GatewayProfile("ws://127.0.0.1:8000", 1001, "ICMarketsSC-Demo", True, ("BTCUSD",)),
        "collector-read-bearer-12345", "USD", m.AssetClass.CRYPTOCURRENCY,
    )
    client = MT5ExecutionClientFactory(options).create(
        name="MT5", config=ExecutionClientConfig(), cache=None,
        clock=SimpleNamespace(timestamp_ns=lambda: 10), trader_id=m.TraderId("COLLECTOR-001"),
    )
    assert isinstance(client, ExecutionClient)
    with pytest.raises(PermissionError):
        asyncio.run(getattr(client, operation)(None))
