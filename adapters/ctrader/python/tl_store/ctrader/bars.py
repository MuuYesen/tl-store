"""Map original cTrader trendbars to Nautilus bars and their temporal semantics."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from nautilus_trader.model import Bar, BarAggregation, Quantity
from tl_store.observation_metadata import ObservationMetadata

from .provider import integer
from .reports import price

_MILLISECOND = 1_000_000
_NY = ZoneInfo("America/New_York")
_PERIODS = {
    (BarAggregation.MINUTE, 1): (1, "M1", 60),
    (BarAggregation.MINUTE, 5): (5, "M5", 300),
    (BarAggregation.MINUTE, 15): (7, "M15", 900),
    (BarAggregation.MINUTE, 30): (8, "M30", 1800),
    (BarAggregation.HOUR, 1): (9, "H1", 3600),
    (BarAggregation.HOUR, 4): (10, "H4", 14400),
    (BarAggregation.DAY, 1): (12, "D1", 86400),
}


def trendbar_period(bar_type):
    if not bar_type.is_standard() or not bar_type.is_externally_aggregated():
        raise NotImplementedError("cTrader serves standard external trendbars")
    spec = bar_type.spec
    try:
        return _PERIODS[spec.aggregation, spec.step]
    except KeyError:
        raise NotImplementedError("This bar interval is unavailable from cTrader") from None


def trendbar_response(request, spec, response, *, end_ns, received_ns):
    code, name, seconds = trendbar_period(request.bar_type)
    if response.get("period") not in (code, name) or (
        "symbolId" in response and integer(response["symbolId"]) != spec.symbol_id
    ):
        raise ValueError("Trendbar identity differs from request")
    rows = response.get("trendbar", [])
    if not isinstance(rows, list) or len(rows) > request.limit:
        raise ValueError("Trendbar result exceeds request bound")

    by_open = {}
    for row in rows:
        opened = integer(row["utcTimestampInMinutes"]) * 60_000_000_000
        low = integer(row["low"])
        delta_open, delta_high, delta_close = (
            integer(row.get(key, 0)) for key in ("deltaOpen", "deltaHigh", "deltaClose")
        )
        volume = integer(row["volume"])
        if not 0 < opened <= end_ns or low <= 0 or not 0 <= min(delta_open, delta_close) <= max(delta_open, delta_close) <= delta_high or volume < 0:
            raise ValueError("Invalid original trendbar OHLC, clock, or volume")
        values = (low + delta_open, low + delta_high, low, low + delta_close, volume)
        if by_open.setdefault(opened, values) != values:
            raise ValueError("Conflicting trendbar timestamp")

    has_more = len(rows) >= request.limit
    next_before = min(by_open) if by_open and has_more else None
    bars, supplements = [], []
    for opened, row in sorted(by_open.items()):
        if request.start_ns is not None and opened < request.start_ns:
            continue
        open_px, high, low, close = (price(Decimal(value) / 100_000, spec) for value in row[:4])
        # Nautilus timestamps the bar at close. Forming bars retain their original
        # incomplete state in the matching supplement.
        closed_at = opened + seconds * 1_000_000_000
        original_day = datetime.fromtimestamp(opened // 1_000_000_000, timezone.utc).astimezone(_NY)
        bars.append(Bar(request.bar_type, open_px, high, low, close, Quantity.from_str(str(row[4])),
                        closed_at, received_ns))
        fields = dict(open_utc_ns=opened, volume_kind="ticks", closed=closed_at <= received_ns,
                      trading_day=(original_day + timedelta(hours=7)).date().isoformat())
        supplements.append(ObservationMetadata("bar", (str(request.bar_type.instrument_id), str(request.bar_type)),
                                               closed_at, received_ns, fields, {}))
    fields = {"status": "ok" if bars else "empty", "complete": bool(bars) and not has_more,
              "next_before_utc_ns": next_before}
    if not bars:
        fields["reason"] = "No source bars in the requested range"
    missing = {"next_before_utc_ns": "No earlier source page indicated"} if next_before is None else {}
    supplements.append(ObservationMetadata("history", (str(request.bar_type.instrument_id), str(request.bar_type)),
                                           end_ns, received_ns, fields, missing))
    return bars, supplements
