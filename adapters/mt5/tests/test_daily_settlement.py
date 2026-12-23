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
