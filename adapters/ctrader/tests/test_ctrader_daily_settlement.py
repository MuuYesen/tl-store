import asyncio

import pytest

from tl_store.ctrader import daily_settlement as ds
from tl_store.settlement import SettlementWindow


def row(identity, operation, delta, at=1_000, **extra):
    return {"operationType": operation, "balanceHistoryId": identity, "delta": delta, "changeBalanceTimestamp": at, **extra}


def test_external_direction_follows_the_platform_table_and_scales_money_digits():
    deposit = ds.classify_row(row(1, 0, 12345), money_digits=2, ccy="USD")
    withdrawal = ds.classify_row(row(2, 1, 5000), money_digits=2, ccy="USD")  # direction fixed by operation, not delta sign
    assert (deposit["kind"], deposit["amount"], deposit["at_ns"]) == ("deposit", "123.45", 1_000_000_000)
    assert (withdrawal["kind"], withdrawal["amount"]) == ("withdrawal", "-50.00")
    assert ds.classify_row(row(3, 30, 700), money_digits=2, ccy="USD")["kind"] == "withdrawal"


def test_performance_operations_are_not_external_and_unknown_types_are_unclassified():
    assert ds.classify_row(row(1, 3, -20), money_digits=2, ccy="USD")["kind"] == "fee"
    assert ds.classify_row(row(2, 999, 20), money_digits=2, ccy="USD")["kind"] == "unclassified"


def test_missing_or_ill_typed_keys_fail_closed():
    for bad in ({"operationType": 0, "balanceHistoryId": 1, "delta": 5},
                row(1, 0, "5"), row(1, 0, 5, moneyDigits=99)):
        with pytest.raises(ValueError):
            ds.classify_row(bad, money_digits=2, ccy="USD")
    with pytest.raises(ValueError):
        ds.classify_row(row(1, 0, 5), money_digits=None, ccy="USD")


def test_repeat_collapses_and_conflict_fails():
    assert len(ds.build_flows([row(1, 0, 5), row(1, 0, 5)], money_digits=2, ccy="USD")) == 1
    with pytest.raises(ValueError):
        ds.build_flows([row(1, 0, 5), row(1, 0, 6)], money_digits=2, ccy="USD")


def test_window_is_paged_by_week_inclusive_bounds():
    calls = []

    async def request(name, payload):
        calls.append((name, payload["fromTimestamp"], payload["toTimestamp"]))
        return {"depositWithdraw": [row(len(calls), 0, 100, at=payload["fromTimestamp"] + 1)]}

    window = SettlementWindow(0, 10 * 86_400 * 10**9)
    flows = asyncio.run(ds.window_flows(request, window, money_digits=2, ccy="USD"))
    assert [c[0] for c in calls] == ["cash_flows", "cash_flows"]
    assert calls[0][1:] == (0, ds.WEEK_MS - 1) and calls[1][1] == ds.WEEK_MS and calls[1][2] == 10 * 86_400_000 - 1
    assert len(flows) == 2 and flows[0]["amount"] == "1.00"


def test_bad_reply_raises():
    async def request(name, payload):
        return {"depositWithdraw": "nope"}

    with pytest.raises(ValueError):
        asyncio.run(ds.window_flows(request, SettlementWindow(0, 10**9), money_digits=2, ccy="USD"))
