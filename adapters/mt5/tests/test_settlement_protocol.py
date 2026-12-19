import asyncio

import pytest

from tl_store.settlement import DailySettlement, DailySettlementSource, SettlementWindow, collect, validate_flows

FLOW = dict(id="1", at_ns=5, kind="deposit", amount="10", ccy="USD", native_type="deal_type_2")


def run(**parts):
    async def ok(value):
        return value

    def fn(value):
        if isinstance(value, Exception):
            async def boom():
                raise value
            return boom
        return lambda: ok(value)
    return asyncio.run(collect(**{k: fn(v) for k, v in parts.items()}))


def test_all_parts_obtained_is_complete():
    result = run(reports=((1,), ()), flows=[FLOW], account="state")
    assert result.complete == dict(fills=True, positions=True, flows=True) and result.error is None
    assert result.positions == () and result.flows == (FLOW,)  # empty tuple = flat, not unknown


def test_a_failing_part_is_none_and_never_hides_the_others():
    result = run(reports=TimeoutError("slow"), flows=[FLOW], account="state")
    assert result.complete == dict(fills=False, positions=False, flows=True)
    assert result.fills is None and "TimeoutError" in result.error and result.account == "state"


def test_invalid_flow_items_make_flows_unknown_not_partial():
    bad = dict(FLOW, kind="gift")
    result = run(reports=((), ()), flows=[FLOW, bad], account=None)
    assert result.flows is None and result.complete["flows"] is False and "invalid broker flow item" in result.error
    with pytest.raises(ValueError):
        validate_flows([dict(FLOW, amount=10)])


def test_window_is_bounded_and_ordered():
    for bad in ((5, 5), (-1, 5), (0, 32 * 86_400 * 10**9), (0.5, 3)):
        with pytest.raises(ValueError):
            SettlementWindow(*bad)


def test_protocol_detection_is_structural_by_method_name():
    class Source:
        async def daily_settlement(self, window):
            return DailySettlement()

    assert isinstance(Source(), DailySettlementSource) and not isinstance(object(), DailySettlementSource)
