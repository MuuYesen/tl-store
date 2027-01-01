"""Shared TradeLearn timeframe to Nautilus quote-bar conversion for cTrader and MT5."""

from nautilus_trader.model import BarAggregation, BarType, PriceType

# TradeLearn TimeFrame integers: MicroSeconds=2 ... Years=8. Hours are Minutes with compression 60.
_AGGREGATIONS = {
    2: "MILLISECOND",
    3: "SECOND",
    4: "MINUTE",
    5: "DAY",
    6: "WEEK",
    7: "MONTH",
    8: "YEAR",
}
_ALLOWED_AGGREGATIONS = (
    BarAggregation.MILLISECOND,
    BarAggregation.SECOND,
    BarAggregation.MINUTE,
    BarAggregation.HOUR,
    BarAggregation.DAY,
    BarAggregation.WEEK,
    BarAggregation.MONTH,
    BarAggregation.YEAR,
)
_PRICES = ("bid", "ask", "mid")
# Promote when the coarser unit is the NA-representable form of the same interval.
_PROMOTE = {
    "MILLISECOND": (1000, "SECOND"),
    "SECOND": (60, "MINUTE"),
    "MINUTE": (60, "HOUR"),
    "HOUR": (24, "DAY"),
}


def _bar(dataname, venue, step, unit, price):
    try:
        return BarType.from_str(f"{dataname}.{venue}-{step}-{unit}-{price.upper()}-INTERNAL")
    except ValueError:
        return None


def compile_quote_bar(*, dataname, venue, timeframe=3, compression=1, price="mid"):
    """Map TL getdata timeframe/compression/price to an INTERNAL quote BarType."""
    if type(timeframe) is not int or timeframe not in _AGGREGATIONS:
        raise ValueError("A TL time-based timeframe representable by NA is required")
    if type(compression) is not int or not 1 <= compression <= 2147483647:
        raise ValueError("Positive bounded integer compression required")
    if price == "last":
        raise ValueError("quote feeds have no last price; use bid, ask or mid")
    if price not in _PRICES:
        raise ValueError("quote feeds support bid, ask or mid prices")
    step = compression
    unit = _AGGREGATIONS[timeframe]
    if timeframe == 2:
        if compression % 1000:
            raise ValueError("NA time bars require exact whole milliseconds")
        step = compression // 1000
    bar = _bar(dataname, venue, step, unit, price)
    while bar is None and unit in _PROMOTE:
        factor, coarser = _PROMOTE[unit]
        if step % factor:
            break
        step //= factor
        unit = coarser
        bar = _bar(dataname, venue, step, unit, price)
    if bar is None:
        raise ValueError("NA time bars require a representable interval")
    # Native model checks its own interval representation. Calendar bounds stay with the NA clock.
    bar.spec.get_interval_ns()
    return bar


def validate_quote_bar(value, *, venue, symbols):
    """Accept INTERNAL BID/ASK/MID time bars for the configured venue symbols."""
    if not isinstance(value, BarType):
        raise TypeError("official BarType required")
    if (str(value.instrument_id.venue) != venue
            or str(value.instrument_id.symbol) not in symbols):
        raise ValueError(f"subscription differs from configured {venue} symbols")
    if (not value.is_internally_aggregated()
            or value.spec.price_type not in (PriceType.BID, PriceType.ASK, PriceType.MID)
            or value.spec.aggregation not in _ALLOWED_AGGREGATIONS):
        raise ValueError("quote feeds require NA internal time bars from BID/ASK/MID quotes")
