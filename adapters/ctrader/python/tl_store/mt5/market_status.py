"""MT5 trading sessions and trade mode mapped to Nautilus ``InstrumentStatus`` semantics.

Pure functions over one gateway ``symbol_sessions`` report: no clock, no I/O. The data client owns timing.
The weekly session table (``SymbolInfoSessionQuote`` / ``SymbolInfoSessionTrade``) and the terminal's server offset
stay inside the adapter; consumers only see ``InstrumentStatus`` and order rejections.

Report: ``quote`` / ``trade`` are seven days (Sunday first) of ``[from, to]`` windows in seconds since 00:00 server
time of that weekday, ``server_offset_s`` is server minus UTC, ``trade_mode`` is ``SYMBOL_TRADE_MODE``.

Mapping (``MarketStatusAction`` names, same fields as Nautilus ``InstrumentStatus``; same shape as the cTrader feed):

====================================  =========  =========  ==========
state                                 action     is_trading is_quoting
====================================  =========  =========  ==========
trade session closed, quote closed    CLOSE      False      False
trade session closed, quote open      QUOTING    False      True
trade session open, mode FULL/LONG/SHORT   TRADING    True       True
trade session open, mode DISABLED     HALT       False      True
trade session open, mode CLOSE_ONLY   PAUSE      False      True
report missing or unreadable          NONE       (unset)    (unset)
====================================  =========  =========  ==========

``ts_event`` is the session edge at which the state began, else the evaluation time. ``next_open_ns`` is filled only
when the session table says when trading resumes.
"""

from bisect import bisect_right
from dataclasses import dataclass

NS = 1_000_000_000
DAY = 86_400
WEEK = 7 * DAY
MARKET_CLOSED_REASON = "MARKET_CLOSED"
# SYMBOL_TRADE_MODE values.
DISABLED, LONG_ONLY, SHORT_ONLY, CLOSE_ONLY, FULL = 0, 1, 2, 3, 4
MODE_NAMES = {DISABLED: "DISABLED", LONG_ONLY: "LONGONLY", SHORT_ONLY: "SHORTONLY",
              CLOSE_ONLY: "CLOSEONLY", FULL: "FULL"}
# Server second of the Sunday 00:00 before the Unix epoch (1970-01-01 was a Thursday).
ORIGIN = -4 * DAY
_BEFORE_WEEKS, _AFTER_WEEKS = 1, 4


def _windows(table):
    """Sorted ``(start, end)`` week-seconds of one week of day windows, Sunday first."""
    if not isinstance(table, list) or len(table) != 7:
        raise ValueError("Session table needs seven days")
    rows = []
    for day, windows in enumerate(table):
        if not isinstance(windows, list):
            raise ValueError("Invalid session day")
        for window in windows:
            if (not isinstance(window, list) or len(window) != 2 or any(type(edge) is not int for edge in window)
                    or not 0 <= window[0] < window[1] <= DAY):
                raise ValueError("Invalid session window")
            rows.append((day * DAY + window[0], day * DAY + window[1]))
    return sorted(rows)


class Sessions:
    """Weekly open windows in server wall-clock seconds, looked up around any UTC instant."""

    def __init__(self, table, offset_s):
        self.week = _windows(table)
        self.offset_s = offset_s

    def at(self, utc_s):
        """``(is_open, edge_before, edge_after)`` in UTC seconds; an edge is None when the table has none nearby."""
        server = utc_s + self.offset_s
        current = (server - ORIGIN) // WEEK
        merged = []
        for number in range(current - _BEFORE_WEEKS, current + _AFTER_WEEKS):
            base = ORIGIN + number * WEEK
            for start, end in self.week:
                a, b = base + start, base + end
                if merged and a <= merged[-1][1]:
                    merged[-1] = (merged[-1][0], max(merged[-1][1], b))
                else:
                    merged.append((a, b))
        if not merged:
            return False, None, None
        # The outermost edges only mark where the unrolled range stops, not a real session edge.
        first, last = merged[0][0], merged[-1][1]

        def real(edge):
            return None if edge is None or edge in (first, last) else edge - self.offset_s

        starts = [start for start, _ in merged]
        index = bisect_right(starts, server) - 1
        if index >= 0 and server < merged[index][1]:
            return True, real(merged[index][0]), real(merged[index][1])
        before = merged[index][1] if index >= 0 else None
        after = merged[index + 1][0] if index + 1 < len(merged) else None
        return False, real(before), real(after)


@dataclass(frozen=True)
class StatusSnapshot:
    action: str
    reason: str
    trading_event: str
    is_trading: object
    is_quoting: object
    ts_event: int
    next_open_ns: object  # int | None, only when the session table gives the next opening
    next_change_ns: object  # int | None, next instant the derived state may change by the table alone

    @property
    def market_open(self):
        return self.action != "CLOSE"

    def fields(self, instrument_id, ts_init):
        """Generic ``instrument_status`` log fields: Nautilus ``InstrumentStatus`` names plus ``next_open_ns``."""
        fields = {
            "instrument_id": str(instrument_id),
            "action": self.action,
            "ts_event": self.ts_event,
            "ts_init": ts_init,
            "reason": self.reason,
            "trading_event": self.trading_event,
        }
        for name in ("is_trading", "is_quoting"):
            if getattr(self, name) is not None:
                fields[name] = getattr(self, name)
        if self.next_open_ns is not None:
            fields["next_open_ns"] = self.next_open_ns
        return fields


def _parse(report):
    mode, offset = report["trade_mode"], report["server_offset_s"]
    if type(mode) is not int or mode not in MODE_NAMES or type(offset) is not int or offset % 900:
        raise ValueError("Invalid session report")
    return mode, Sessions(report["quote"], offset), Sessions(report["trade"], offset)


def status_at(report, now_ns):
    """Derive the instrument status at ``now_ns`` from one gateway ``symbol_sessions`` report."""
    try:
        mode, quote, trade = _parse(report)
    except (ValueError, KeyError, TypeError):
        return StatusSnapshot("NONE", "session table unreadable", "schedule_unreadable", None, None, now_ns, None, None)
    now_s = now_ns // NS
    trade_open, trade_before, trade_after = trade.at(now_s)
    quote_open, quote_before, quote_after = quote.at(now_s)

    def ns(value, default=None):
        return default if value is None else value * NS

    def soonest(*edges):
        edges = [edge for edge in edges if edge is not None]
        return min(edges) * NS if edges else None

    if trade_open:
        ends = ns(trade_after)
        if mode == DISABLED:
            return StatusSnapshot("HALT", "broker trade mode DISABLED", "trade_mode", False, True, now_ns, None, ends)
        if mode == CLOSE_ONLY:
            return StatusSnapshot("PAUSE", "broker trade mode CLOSEONLY", "trade_mode", False, True, now_ns, None, ends)
        return StatusSnapshot("TRADING", "session open", "session_open", True, True, ns(trade_before, now_ns), None, ends)
    if quote_open:
        return StatusSnapshot("QUOTING", "trade session closed", "trade_closed", False, True,
                              ns(trade_before, now_ns), ns(trade_after), soonest(trade_after, quote_after))
    # Closed: the state began at the later of the two session ends; the market reopens with the trade session.
    began = [edge for edge in (trade_before, quote_before) if edge is not None]
    return StatusSnapshot("CLOSE", "outside session table", "session_closed", False, False,
                          ns(max(began), now_ns) if began else now_ns, ns(trade_after), ns(trade_after))


def order_block_reason(report, now_ns, reduce_only):
    """Why a new market order must not be sent now, or None. An unknown table never blocks (the broker decides)."""
    snapshot = status_at(report, now_ns)
    if snapshot.action in {"CLOSE", "QUOTING", "HALT"} or (snapshot.action == "PAUSE" and not reduce_only):
        return f"{MARKET_CLOSED_REASON}: {snapshot.reason}"
    return None


def session_window(report, now_ns):
    """``(start_ns, end_ns)`` of the trade session holding ``now_ns``, else of the next one; None where unknown.

    This is what a data feed reports as its real ``sessionstart`` / ``sessionend``; an edge the table does not
    bound (an always-open symbol) is None.
    """
    try:
        _, _, trade = _parse(report)
    except (ValueError, KeyError, TypeError):
        return None
    now_s = now_ns // NS
    inside, before, after = trade.at(now_s)
    if inside:
        return (None if before is None else before * NS, None if after is None else after * NS)
    if after is None:
        return None
    _, start, end = trade.at(after)
    return after * NS, None if end is None else end * NS
