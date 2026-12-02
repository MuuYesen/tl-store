import asyncio
from decimal import Decimal

import pytest
from nautilus_trader import model as m

from test_execution import CONTRACT, ORDER, DEAL
from tl_store.mt5.gateway import MT5GatewayError
from tl_store.mt5.market_data import MT5Contract
from tl_store.mt5.reconciliation import MT5Reconciler


FIRST = dict(ORDER, type_filling=1, price_open="61000.00", comment="C01")
CLOSE = dict(FIRST, ticket=88, type=1, time_setup_msc=1010, time_done_msc=1011, comment="C02")
CLOSE_DEAL = dict(DEAL, ticket=89, order=88, type=1, entry=1, time_msc=1011)
POSITION = dict(identifier=999, ticket=4321, symbol="BTCUSD", type=0, magic=123,
                volume="0.02", price_open="61000.00", time_update_msc=1001)


def setup(responses):
    calls = []

    async def request(op, params):
        key = (op, tuple(sorted(params.items())))
        calls.append(key)
        response = responses[key]
        if callable(response):
            response = response()
        return response

    contract = MT5Contract.from_symbol(CONTRACT, m.AssetClass.CRYPTOCURRENCY, 1)
    reconciler = MT5Reconciler(request, {"BTCUSD": contract}, m.AccountId("MT5-53092700"),
                              m.Currency.from_str("USD"), lambda source, *_identity: source,
                              lambda row: m.ClientOrderId(row["comment"]),
                              lambda: 10_000_000_000)
    return reconciler, calls


def test_window_seed_restores_both_ends_of_a_closed_hedged_position():
    span = (("end", 10), ("start", 9))
    r, calls = setup({
        ("positions", ()): [],
        ("orders", ()): [],
        ("history_orders", span): [CLOSE],
        ("deals", span): [CLOSE_DEAL],
        ("history_orders", (("position", 999),)): [FIRST, CLOSE],
        ("deals", (("position", 999),)): [DEAL, CLOSE_DEAL],
    })
    snapshot = asyncio.run(r.snapshot(dict(span)))
    assert len(snapshot.positions) == 0
    assert [report.venue_order_id for report in snapshot.orders] == [m.VenueOrderId("77"), m.VenueOrderId("88")]
    assert [report.trade_id for report in snapshot.fills] == [m.TradeId("78"), m.TradeId("89")]
    assert snapshot.fills[0].last_qty.as_decimal() == Decimal("0.02")
    assert snapshot.fills[0].commission.as_decimal() == Decimal("0.10")
    assert snapshot.orders[0].client_order_id == m.ClientOrderId("C01")
    assert calls.count(("positions", ())) == 2


def test_nonflat_snapshot_uses_stable_position_identifier_not_mutable_ticket():
    span = (("end", 10), ("start", 9))
    r, _ = setup({
        ("positions", ()): [POSITION],
        ("orders", ()): [],
        ("history_orders", span): [],
        ("deals", span): [],
        ("history_orders", (("position", 999),)): [FIRST],
        ("deals", (("position", 999),)): [DEAL],
    })
    snapshot = asyncio.run(r.snapshot(dict(span)))
    assert snapshot.positions[0].venue_position_id == m.PositionId("999")
    assert snapshot.positions[0].quantity.as_decimal() == Decimal("0.02")


@pytest.mark.parametrize("mismatch", ["missing_open", "changed_duplicate", "changed_inventory"])
def test_conflicting_lifecycle_never_yields_a_partial_reconciliation(mismatch):
    span = (("end", 10), ("start", 9))
    history = [FIRST, CLOSE]
    facts = [] if mismatch == "missing_open" else [dict(DEAL, price="1"), CLOSE_DEAL]
    seed = [DEAL, CLOSE_DEAL] if mismatch == "changed_duplicate" else [CLOSE_DEAL]
    positions = iter(([], [POSITION]))
    if mismatch == "changed_inventory":
        facts = [DEAL, CLOSE_DEAL]
    r, _ = setup({
        ("positions", ()): (lambda: next(positions)) if mismatch == "changed_inventory" else [],
        ("orders", ()): [],
        ("history_orders", span): [CLOSE],
        ("deals", span): seed,
        ("history_orders", (("position", 999),)): history,
        ("deals", (("position", 999),)): facts,
        ("deals", (("order", 77),)): [DEAL] if mismatch != "missing_open" else [],
        ("deals", (("order", 88),)): [CLOSE_DEAL] if mismatch != "missing_open" else [],
    })
    with pytest.raises(MT5GatewayError, match="RECONCILIATION_UNVERIFIED"):
        asyncio.run(r.snapshot(dict(span)))


def test_order_ticket_fills_back_a_seeded_missing_deal(tmp_path):
    span = (("end", 10), ("start", 9))
    r, calls = setup({
        ("positions", ()): [],
        ("orders", ()): [],
        ("history_orders", span): [CLOSE],
        ("deals", span): [CLOSE_DEAL],
        ("history_orders", (("position", 999),)): [FIRST, CLOSE],
        ("deals", (("position", 999),)): [CLOSE_DEAL],
        ("deals", (("order", 77),)): [DEAL],
    })
    snapshot = asyncio.run(r.snapshot(dict(span)))
    assert len(snapshot.fills) == 2
    assert ("deals", (("order", 77),)) in calls


def test_inconsistent_live_orders_prohibit_a_mass_snapshot():
    span = (("end", 10), ("start", 9))
    late = iter(([], [dict(FIRST, state=1, position_id=0, volume_current="0.02", time_done_msc=0)]))
    r, _ = setup({
        ("positions", ()): [],
        ("orders", ()): (lambda: next(late)),
        ("history_orders", span): [],
        ("deals", span): [],
    })
    with pytest.raises(MT5GatewayError, match="RECONCILIATION_UNVERIFIED"):
        asyncio.run(r.snapshot(dict(span)))


def test_reports_reject_filled_order_without_full_executed_volume():
    span = (("end", 10), ("start", 9))
    bad_order = dict(FIRST, state=4, volume_current="0.01")
    bad_deal = dict(DEAL, volume="0.01")
    open_position = dict(POSITION, volume="0.01")
    r, _ = setup({
        ("positions", ()): [open_position],
        ("orders", ()): [],
        ("history_orders", span): [bad_order],
        ("deals", span): [bad_deal],
        ("history_orders", (("position", 999),)): [bad_order],
        ("deals", (("position", 999),)): [bad_deal],
    })
    with pytest.raises(MT5GatewayError, match="RECONCILIATION_UNVERIFIED"):
        asyncio.run(r.snapshot(dict(span)))
