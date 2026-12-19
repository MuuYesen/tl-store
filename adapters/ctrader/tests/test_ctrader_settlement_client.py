import asyncio
from types import SimpleNamespace

from nautilus_trader import model as m, live

from tl_store.ctrader import CTraderConfig, VerifiedDealEconomics
from tl_store.ctrader.factories import CTraderExecutionClientFactory
from tl_store.settlement import SettlementWindow

NOW = 1_767_000_000_000_000_000
DAY = 86_400 * 10**9


def make_client(transport):
    options = CTraderConfig(42, ("EURUSD",), ("FX",),
                            economics=VerifiedDealEconomics(81, 42, 2, "USD", "charge_negative", "offline fixture"))
    client = CTraderExecutionClientFactory(options).create(
        name="CTRADER", config=live.ExecutionClientConfig(), cache=None,
        clock=SimpleNamespace(timestamp_ns=lambda: NOW), trader_id=m.TraderId("STRATEGY-001"))
    client.transport = transport
    instrument = SimpleNamespace(id=m.InstrumentId.from_str("EURUSD.CTRADER"), price_precision=5, size_precision=2)
    client.contracts[7] = SimpleNamespace(symbol_id=7, instrument=instrument)
    return client


def deal(identity, at):
    return dict(dealId=identity, orderId=3, positionId=4, symbolId=7, volume=120, filledVolume=120, tradeSide="BUY",
                dealStatus="FILLED", createTimestamp=at, executionTimestamp=at, executionPrice="1.23456",
                moneyDigits=2, commission=-12)


class Transport:
    def __init__(self, replies):
        self.replies, self.calls = replies, []

    async def request(self, name, payload):
        self.calls.append((name, payload["fromTimestamp"], payload["toTimestamp"]))
        return self.replies(name, payload)


def test_truncated_history_pages_are_split_and_merged_never_taken_as_complete():
    def replies(name, payload):
        low, high = payload["fromTimestamp"], payload["toTimestamp"]
        if high - low > 500:
            return {"hasMore": True}
        return {"hasMore": False, "deal": [deal(1 if low < 500 else 2, low + 1)]}

    transport = Transport(replies)
    client = make_client(transport)
    fills = asyncio.run(client._window_fills(SettlementWindow(0, 1_000 * 10**6)))
    assert len(fills) == 2 and [c[1:] for c in transport.calls][0] == (0, 999)


def test_settlement_without_a_reported_account_fails_closed_per_part_and_never_raises():
    def replies(name, payload):
        return {"hasMore": False, "deal": [deal(1, 5)]} if name == "deals" else {"depositWithdraw": []}

    client = make_client(Transport(replies))
    result = asyncio.run(client.daily_settlement(SettlementWindow(0, DAY)))
    # no cache account in this fixture: account and flows are not obtained, fills/positions still are
    assert result.account is None and result.flows is None and result.error
    assert result.complete == dict(fills=True, positions=True, flows=False)
    assert len(result.fills) == 1 and result.positions == ()
