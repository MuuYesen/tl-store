"""Bounded IC Markets native bar queries and broker-wall-time projection."""

import asyncio
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import time

from websockets.exceptions import WebSocketException

from nautilus_trader.model import Bar, BarAggregation, Price, PriceType, Quantity

from ..observation_metadata import ObservationMetadata
from .broker_calendar import clock_candidates, offset_at_utc
from .gateway import MT5GatewayError
from .quote_recovery import validate_quote


_PERIODS = {
    (BarAggregation.MINUTE, 1): (1, 60),
    (BarAggregation.MINUTE, 5): (5, 300),
    (BarAggregation.MINUTE, 15): (15, 900),
    (BarAggregation.MINUTE, 30): (30, 1800),
    (BarAggregation.HOUR, 1): (16385, 3600),
    (BarAggregation.HOUR, 4): (16388, 14400),
    (BarAggregation.DAY, 1): (16408, 86400),
}
_PRICE_FIELDS = ("open", "high", "low", "close")
_VOLUME_FIELDS = ("tick_volume", "spread", "real_volume")
_RATE_FIELDS = {"time", *_PRICE_FIELDS, *_VOLUME_FIELDS}
_FIRST_MS = 1167609600000  # US DST rules since 2007.
_MAX_PAGE = 1000
_ANCHOR_MAX_AGE_NS = 15_000_000_000
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class BarsError(ValueError):
    pass


def _timestamp_ns(stamp):
    if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
        raise BarsError("invalid_request")
    elapsed = stamp - _EPOCH
    return (elapsed.days * 86400 + elapsed.seconds) * 10**9 + elapsed.microseconds * 1000


async def _observed_clock(gateway, symbol):
    """Require two current, advancing, decision-ready quotes from one gateway session."""
    await gateway.subscribe(symbol)
    previous = None
    while True:
        row = await gateway.next_event()
        if row.get("event") == "gap":
            raise BarsError("clock_unverified")
        if row.get("event") != "quote" or row.get("decision_ready") is not True:
            continue
        try:
            validate_quote(row, symbol)
        except MT5GatewayError as error:
            raise BarsError("clock_unverified") from error
        recv = row["gateway_received_ns"]
        if not -1_000_000_000 <= time.time_ns() - recv <= _ANCHOR_MAX_AGE_NS:
            continue
        offset = offset_at_utc(recv // 10**9)
        if abs(row["time_msc"] - recv // 1_000_000 - offset * 1000) > 1000:
            raise BarsError("clock_unverified")
        if previous is not None:
            if (row["session"] != previous["session"]
                    or offset != offset_at_utc(previous["gateway_received_ns"] // 10**9)):
                raise BarsError("clock_unverified")
            if any(row[key] <= previous[key] for key in ("time_msc", "sequence", "gateway_received_ns")):
                continue
            return row["time_msc"], row["time_msc"] - offset * 1000
        previous = row


def _native_price(raw):
    if type(raw) not in (int, float, str) or len(str(raw)) > 64:
        raise BarsError("native_invalid")
    try:
        exact = Decimal(str(raw))
        if not exact.is_finite() or exact <= 0 or exact >= Decimal("1e20") or abs(exact.as_tuple().exponent) > 30:
            raise BarsError("native_invalid")
        price = Price.from_str(format(exact.normalize(), "f"))
        if price.as_decimal() != exact:
            raise BarsError("native_invalid")
    except (InvalidOperation, OverflowError, ValueError) as error:
        raise BarsError("native_invalid") from error
    return price, exact


def _rate(row, width, broker_asof_ms):
    if (not isinstance(row, dict) or row.keys() != _RATE_FIELDS or type(row["time"]) is not int
            or not _FIRST_MS // 1000 <= row["time"] <= broker_asof_ms // 1000
            or row["time"] % width != 0 or any(type(row[key]) is not int or not 0 <= row[key] < 2**63
                                               for key in _VOLUME_FIELDS)):
        raise BarsError("native_invalid")
    prices, exact = zip(*(_native_price(row[key]) for key in _PRICE_FIELDS))
    opening, high, low, closing = exact
    if not low <= min(opening, closing) <= max(opening, closing) <= high:
        raise BarsError("native_invalid")
    start = clock_candidates(row["time"])
    end = clock_candidates(row["time"] + width)
    # Repeated or skipped broker boundaries cannot be identified from a raw wall time alone.
    if len(start) != 1 or len(end) != 1:
        return None
    try:
        ticks = Quantity.from_str(str(row["tick_volume"]))
    except (OverflowError, ValueError) as error:
        raise BarsError("native_invalid") from error
    if ticks.as_decimal() != row["tick_volume"]:
        raise BarsError("native_invalid")
    return start[0][0], end[0][0], row["time"], prices, ticks


async def _page(gateway, symbol, timeframe, width, start_ms, end_ms, limit, clock):
    broker_asof_ms, observed_utc_ms = clock
    query_end = min(end_ms, observed_utc_ms)
    if start_ms > query_end:
        return [], False
    broker_end = query_end // 1000 + offset_at_utc(query_end // 1000)
    bars, may_have_more = [], False
    for _ in range(2):
        page_size = min(limit - len(bars) + 16, _MAX_PAGE)
        rows = await gateway.request("bars_page", dict(
            symbol=symbol, timeframe=timeframe, end=broker_end, count=page_size))
        if not isinstance(rows, list) or len(rows) > page_size:
            raise BarsError("native_invalid")
        times = [row.get("time") if isinstance(row, dict) else None for row in rows]
        if any(type(stamp) is not int or stamp > broker_end for stamp in times) or times != sorted(set(times)):
            raise BarsError("native_invalid")
        may_have_more = len(rows) == page_size
        for row in rows:
            bar = _rate(row, width, broker_asof_ms)
            if bar is not None and start_ms <= bar[0] * 1000 <= query_end:
                bars.append(bar)
        if rows and times[0] < start_ms // 1000 + offset_at_utc(start_ms // 1000):
            may_have_more = False
        if len(bars) > limit or not may_have_more or not rows:
            break
        broker_end = times[0] - 1
    bars.sort(key=lambda row: row[0])
    more = len(bars) > limit or may_have_more
    if more and not bars:
        raise BarsError("clock_unverified")
    return bars[-limit:], more


def request_bounds(request):
    bounds = []
    for key in ("start", "end"):
        stamp = getattr(request, key + "_ns", None)
        if stamp is None:
            date = getattr(request, key, None)
            if date is not None:
                stamp = _timestamp_ns(date)
        if stamp is not None and (type(stamp) is not int or not 0 <= stamp < 2**64):
            raise BarsError("invalid_request")
        bounds.append(stamp)
    return tuple(bounds)


async def native_bars(request, open_gateway, *, server):
    bar_type = request.bar_type
    symbol = bar_type.instrument_id.symbol.value
    reference = (str(bar_type.instrument_id), str(bar_type))
    period = _PERIODS.get((bar_type.spec.aggregation, bar_type.spec.step))
    bars, metadata, summary = [], [], dict(status="unsupported", complete=False)
    observed_ns = time.time_ns()
    if period is None or not bar_type.is_standard() or not bar_type.is_externally_aggregated():
        summary["reason"] = "interval is not answerable from native history"
    elif bar_type.spec.price_type != PriceType.BID:
        summary["reason"] = "price basis is not answerable from native history"
    else:
        try:
            if server != "ICMarketsSC-Demo":
                raise BarsError("clock_unverified")
            limit = request.limit
            current_ms = time.time_ns() // 1_000_000
            start_ns, end_ns = request_bounds(request)
            start_ms = (start_ns + 999_999) // 1_000_000 if start_ns is not None else _FIRST_MS
            end_ms = end_ns // 1_000_000 if end_ns is not None else current_ms
            if (type(limit) is not int or not 1 <= limit <= _MAX_PAGE
                    or not _FIRST_MS <= start_ms <= end_ms <= current_ms + 30_000):
                raise BarsError("invalid_request")
            async with asyncio.timeout(7), open_gateway() as gateway:
                try:
                    async with asyncio.timeout(3):
                        clock = await _observed_clock(gateway, symbol)
                except TimeoutError as error:
                    raise BarsError("clock_unverified") from error
                page, has_more = await _page(gateway, symbol, *period, start_ms, end_ms, limit, clock)
            observed_ns = time.time_ns()
            for opening, closing, wall, prices, ticks in page:
                bar = Bar(bar_type, *prices, ticks, closing * 10**9, observed_ns)
                bars.append(bar)
                metadata.append(ObservationMetadata(
                    "bar", reference, bar.ts_event, bar.ts_init,
                    dict(open_utc_ns=opening * 10**9, closed=closing * 1000 <= clock[1],
                         trading_day=datetime.fromtimestamp(wall, timezone.utc).date().isoformat(),
                         volume_kind="ticks"), {},
                ))
            summary = dict(status="ok" if bars else "empty", complete=not has_more)
            if not bars:
                summary["reason"] = "no bars in the requested range"
            if has_more:
                summary["next_before_utc_ns"] = metadata[0].fields["open_utc_ns"]
        except BarsError as error:
            summary = dict(status="error", reason=str(error), complete=False)
        except (MT5GatewayError, OSError, TimeoutError, WebSocketException):
            summary = dict(status="error", reason="native_unavailable", complete=False)
    if not bars:
        observed_ns = time.time_ns()
    metadata.append(ObservationMetadata("history", reference, 0, observed_ns, summary, {}))
    try:
        start, end = request_bounds(request)
    except BarsError:
        start = end = None
    return bars, [item.to_dict() for item in metadata], start, end, observed_ns
