import asyncio
from decimal import Decimal

import pytest

from tl_store.mt5 import daily_settlement as ds


def deal(ticket, type_, profit=0, time_msc=1_000, **extra):
    return {"ticket": ticket, "type": type_, "time_msc": time_msc, "profit": profit, **extra}


def test_balance_sign_decides_deposit_or_withdrawal():
    assert ds.classify_flow(deal(1, 2, 100.5))["kind"] == "deposit"
    assert ds.classify_flow(deal(2, 2, -40))["kind"] == "withdrawal"
    assert ds.classify_flow(deal(3, 2, 0))["kind"] == "unclassified"


def test_non_trading_kinds_and_unknown_never_become_cash_flows():
    assert ds.classify_flow(deal(1, 12, 1.2))["kind"] == "interest"
    assert ds.classify_flow(deal(2, 4, -3))["kind"] == "fee"
    assert ds.classify_flow(deal(3, 3, 500))["kind"] == "deposit"  # credit is external, as in the strategy flow monitor
    assert ds.classify_flow(deal(3, 3, 500))["native_type"] == "deal_type_3"
    assert [ds.classify_flow(deal(i, t, 1))["kind"] for i, t in enumerate((5, 6, 99))] == ["unclassified"] * 3
    assert ds.classify_flow(deal(5, 0, 7)) is None and ds.classify_flow(deal(6, 1, 7)) is None
    assert ds.classify_flow(deal(7, 13, -2))["kind"] == "correction"  # canceled-trade reversal: performance item


def test_amount_is_decimal_text_and_missing_type_is_rejected():
    item = ds.classify_flow(deal(1, 2, 0.1, commission=0.2))
    assert Decimal(item["amount"]) == Decimal("0.3") and item["at_ns"] == 1_000_000_000
    with pytest.raises(ValueError):
        ds.classify_flow({"ticket": 1, "time_msc": 1})


def test_page_overlap_collapses_but_conflict_fails():
    same = [deal(1, 2, 10), deal(1, 2, 10)]
    assert len(ds.build_flows(same, ccy="USD")) == 1
    with pytest.raises(ValueError):
        ds.build_flows([deal(1, 2, 10), deal(1, 2, 11)], ccy="USD")


class Gateway:
    def __init__(self, pages=None, fail_at=None):
        self.calls, self.fail_at, self.pages = [], fail_at, pages or {}

    async def request(self, op, params):
        self.calls.append((op, params["start"], params["end"]))
        if self.fail_at == len(self.calls):
            raise RuntimeError("gateway down")
        return self.pages.get(params["start"], [])


def window(days):
    from tl_store.settlement import SettlementWindow
    return SettlementWindow(0, days * 86_400 * 10**9)


def test_window_flows_pages_by_day_and_keeps_only_non_trading_deals():
    gw = Gateway({0: [deal(9, 2, 50, 5), deal(8, 0, 1, 6)], 86400: [deal(10, 12, 2, 86_500_000)]})
    flows = asyncio.run(ds.window_flows(gw.request, window(2), ccy="USD"))
    assert [c[1:] for c in gw.calls] == [(0, 86400), (86400, 172800)]
    assert [(f["id"], f["kind"], f["ccy"]) for f in flows] == [("9", "deposit", "USD"), ("10", "interest", "USD")]


def test_failed_page_raises_so_the_caller_reports_not_obtained():
    gw = Gateway({0: [deal(9, 2, 50)]}, fail_at=2)
    with pytest.raises(RuntimeError):
        asyncio.run(ds.window_flows(gw.request, window(2), ccy="USD"))


def test_a_page_the_gateway_calls_too_large_is_halved_until_it_fits():
    from tl_store.mt5.gateway import MT5GatewayError

    class Busy:
        """Refuses any page longer than 3 hours; rows are the deals whose time falls in the asked range."""
        def __init__(self):
            self.calls = []

        async def request(self, op, params):
            self.calls.append((params["start"], params["end"]))
            if params["end"] - params["start"] > 3 * 3600:
                raise MT5GatewayError("RESPONSE_TOO_LARGE", "too many deals")
            return [deal(t, 12, 1, t * 1000) for t in range(params["start"], params["end"], 1800)]

    gw = Busy()
    rows = asyncio.run(ds.fetch_window(gw, 0, 86400))
    assert sorted(r["ticket"] for r in rows) == list(range(0, 86400, 1800))  # every deal once, none lost or doubled
    assert all(end - start <= 3 * 3600 for start, end in gw.calls[1:] if end - start <= 3 * 3600) and len(gw.calls) > 8


def test_other_gateway_errors_and_an_unsplittable_second_still_raise():
    from tl_store.mt5.gateway import MT5GatewayError

    class Down:
        def __init__(self, code):
            self.code = code

        async def request(self, op, params):
            raise MT5GatewayError(self.code, "x")

    for code in ("UNAVAILABLE", "RESPONSE_TOO_LARGE"):
        with pytest.raises(MT5GatewayError):
            asyncio.run(ds.fetch_window(Down(code), 0, 4))


def trade_deal(ticket, entry, volume, price, *, profit=0, commission=0, swap=0, fee=0, symbol="BTCUSD"):
    return {"ticket": ticket, "type": 0 if entry == 0 else 1, "entry": entry, "volume": volume, "price": price,
            "profit": profit, "commission": commission, "swap": swap, "fee": fee, "symbol": symbol,
            "time_msc": 1_000 + ticket}


def test_deal_summary_splits_open_close_and_keeps_the_brokers_own_profit_swap_fee():
    deals = [trade_deal(1, 0, "0.01", "100", commission=-0.1), trade_deal(2, 1, "0.01", "101", profit=1, swap=-0.2),
             trade_deal(3, 1, "0.02", "102", profit=-3, fee=-0.5), trade_deal(4, 2, "0.01", "100")]
    out = ds.summarize_deals(deals, lambda symbol, lots: Decimal(str(lots)) * 100)  # contract size 100
    assert out["count"] == 4
    assert out["open"] == {"count": 1, "quantity": "1.00", "notional": "100.00", "commission": "-0.1", "fee": "0",
                           "swap": "0", "profit": "0"}
    assert out["close"]["count"] == 2 and out["close"]["quantity"] == "3.00" and out["close"]["profit"] == "-2"
    assert out["close"]["swap"] == "-0.2" and out["close"]["fee"] == "-0.5"
    assert out["other"]["count"] == 1  # an in/out (reversal) deal is neither an open nor a close
    assert out["total"]["quantity"] == "5.00" and out["total"]["notional"] == "505.00"


def test_a_field_the_source_does_not_have_is_not_written_and_a_flat_day_is_just_zero():
    from tl_store.settlement import summarize_fills
    from decimal import Decimal as D
    rows = [{"quantity": D(1), "notional": D(10), "commission": D(-1)}, {"quantity": D(2), "notional": D(30)}]
    out = summarize_fills(rows)
    assert out == {"count": 2, "total": {"quantity": "3", "notional": "40"}}  # one row lacks commission: no partial sum
    assert summarize_fills([]) == {"count": 0, "total": {}}


def test_the_same_ticket_with_other_content_is_an_error_and_an_exact_repeat_collapses():
    twice = trade_deal(1, 0, "0.01", "100")
    assert ds.summarize_deals([twice, dict(twice)], lambda s, v: Decimal(str(v)))["count"] == 1
    with pytest.raises(ValueError, match="repeated with different content"):
        ds.summarize_deals([twice, trade_deal(1, 0, "0.02", "100")], lambda s, v: Decimal(str(v)))


def test_mt5_daily_settlement_fetches_deals_once_and_feeds_summary_and_flows():
    import asyncio as aio
    from types import SimpleNamespace

    from tl_store.mt5.native_execution import MT5ExecutionClient as Client

    class Transport:
        def __init__(self):
            self._lock, self.requests = aio.Lock(), []
            self.gateway = SimpleNamespace(request=self.request)

        async def request(self, op, params=None):
            self.requests.append(op)
            if op == "deals":
                return [trade_deal(1, 0, "0.01", "100"), deal(9, 2, 50, 5)]
            raise RuntimeError("account unavailable")  # the account part fails: the others must still come back

    class Reconciler:
        units_of = staticmethod(lambda symbol, lots: Decimal(str(lots)))

        async def open_positions(self):
            return ()

    transport = Transport()
    fake = SimpleNamespace(transport=transport, options=SimpleNamespace(timeout=5, currency="USD"),
                           _reconciler=Reconciler())
    result = asyncio.run(Client.daily_settlement(fake, window(1)))
    assert transport.requests.count("deals") == 1  # one fetch for both the summary and the flows
    assert result.fills["count"] == 1 and result.positions == () and [f["kind"] for f in result.flows] == ["deposit"]
    assert result.account is None and result.complete == dict(fills=True, positions=True, flows=True)
    assert "account" in result.error
