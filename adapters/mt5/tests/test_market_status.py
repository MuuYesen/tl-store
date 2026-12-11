"""MT5 session table + trade mode -> Nautilus InstrumentStatus semantics (pure, no I/O)."""
from datetime import datetime, timezone

import pytest

from tl_store.mt5.market_status import NS, order_block_reason, status_at

FULL = [[0, 86400]]
# Mon-Thu all day, Fri until 23:55, weekend closed; broker server time is UTC+2 (the BTCUSD shape).
TRADE = [[], FULL, FULL, FULL, FULL, [[0, 23 * 3600 + 55 * 60]], []]


def report(trade=TRADE, quote=None, mode=4, offset=7200):
    return dict(symbol="BTCUSD", trade_mode=mode, server_offset_s=offset,
                quote=TRADE if quote is None else quote, trade=trade, gateway_received_ns=1)


def utc(day, hour, minute=0):
    return int(datetime(2026, 12, day, hour, minute, tzinfo=timezone.utc).timestamp()) * NS


def test_open_midweek_reports_trading_with_session_edges():
    snap = status_at(report(), utc(9, 12))  # Wednesday
    assert (snap.action, snap.is_trading, snap.is_quoting) == ("TRADING", True, True)
    assert snap.ts_event == utc(6, 22)  # Monday 00:00 server = Sunday 22:00Z
    assert snap.next_change_ns == utc(11, 21, 55)  # Friday 23:55 server = 21:55Z
    assert snap.next_open_ns is None


def test_weekend_is_close_with_next_open_and_last_close_as_start():
    snap = status_at(report(), utc(12, 12))  # Saturday
    assert (snap.action, snap.is_trading, snap.is_quoting) == ("CLOSE", False, False)
    assert snap.ts_event == utc(11, 21, 55)
    assert snap.next_open_ns == utc(13, 22) == snap.next_change_ns
    fields = snap.fields("BTCUSD.MT5", 5)
    assert fields["next_open_ns"] > fields["ts_event"] and fields["action"] == "CLOSE"


def test_boundaries_are_exact():
    assert status_at(report(), utc(11, 21, 54)).action == "TRADING"
    assert status_at(report(), utc(11, 21, 55)).action == "CLOSE"
    assert status_at(report(), utc(13, 21, 59)).action == "CLOSE"
    assert status_at(report(), utc(13, 22)).action == "TRADING"


def test_quote_session_open_while_trading_closed_is_quoting():
    quote = [[], FULL, FULL, FULL, FULL, FULL, []]
    snap = status_at(report(quote=quote), utc(11, 21, 57))  # 23:57 server: after the trade close, before quotes end
    assert (snap.action, snap.is_trading, snap.is_quoting) == ("QUOTING", False, True)
    assert snap.next_open_ns == utc(13, 22)


def test_always_open_has_no_edges():
    week = [FULL] * 7
    snap = status_at(report(trade=week, quote=week), utc(12, 12))
    assert (snap.action, snap.next_change_ns, snap.next_open_ns) == ("TRADING", None, None)


def test_window_crossing_saturday_midnight_continues_into_sunday():
    week = [[[0, 7200]], [], [], [], [], [], [[79200, 86400]]]  # Saturday 22:00-24:00 then Sunday 00:00-02:00
    table = report(trade=week, quote=week, offset=0)
    snap = status_at(table, utc(13, 1))  # Sunday 01:00
    assert snap.action == "TRADING" and snap.ts_event == utc(12, 22) and snap.next_change_ns == utc(13, 2)
    assert status_at(table, utc(12, 23)).action == "TRADING"
    assert status_at(table, utc(13, 3)).action == "CLOSE"


@pytest.mark.parametrize("mode, action, trading", [(0, "HALT", False), (3, "PAUSE", False), (1, "TRADING", True),
                                                   (2, "TRADING", True), (4, "TRADING", True)])
def test_trade_mode_maps_onto_the_native_actions(mode, action, trading):
    snap = status_at(report(mode=mode), utc(9, 12))
    assert (snap.action, snap.is_trading) == (action, trading)


def test_unreadable_report_is_none_not_a_closed_market():
    for broken in ({}, dict(report(), trade=[[]] * 6), dict(report(), server_offset_s=7201),
                   dict(report(), trade_mode=9), dict(report(), trade=[[[5, 5]]] * 7)):
        snap = status_at(broken, utc(9, 12))
        assert (snap.action, snap.is_trading, snap.is_quoting) == ("NONE", None, None)
        assert order_block_reason(broken, utc(9, 12), False) is None


def test_orders_are_refused_only_when_the_market_is_closed():
    assert order_block_reason(report(), utc(9, 12), False) is None
    assert order_block_reason(report(), utc(12, 12), False).startswith("MARKET_CLOSED")
    assert order_block_reason(report(mode=0), utc(9, 12), True).startswith("MARKET_CLOSED")
    assert order_block_reason(report(mode=3), utc(9, 12), False).startswith("MARKET_CLOSED")
    assert order_block_reason(report(mode=3), utc(9, 12), True) is None  # close-only still allows reducing


def test_session_window_is_the_current_or_next_trade_session():
    from tl_store.mt5.market_status import session_window
    assert session_window(report(), utc(9, 12)) == (utc(6, 22), utc(11, 21, 55))
    assert session_window(report(), utc(12, 12)) == (utc(13, 22), utc(18, 21, 55))
    assert session_window(dict(report(), trade=[FULL] * 7), utc(9, 12)) == (None, None)
    assert session_window({}, utc(9, 12)) is None
