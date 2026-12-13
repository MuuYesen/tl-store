"""Project full native MT5 DOM snapshots to Nautilus level-two depth."""

from decimal import Decimal

from nautilus_trader.model import BookOrder, OrderBookDepth, OrderSide, Price, Quantity, RecordFlag

from ..observation_metadata import ObservationMetadata
from .gateway import MT5GatewayError
from .quote_recovery import IDENTIFIER, WIRE_PRICE


_DEPTH_NUMBERS = ("sequence", "gateway_received_ns")
_DEPTH_FIELDS = {"event", "symbol", "session", "levels", *_DEPTH_NUMBERS}
_FLAGS = RecordFlag.F_MBP.value | RecordFlag.F_LAST.value


def _validate(raw, symbol):
    if (not isinstance(raw, dict) or raw.keys() != _DEPTH_FIELDS
            or raw["event"] != "depth" or raw["symbol"] != symbol
            or not isinstance(raw["session"], str) or not IDENTIFIER.fullmatch(raw["session"])
            or any(type(raw[key]) is not int or not 0 < raw[key] < 2**64 for key in _DEPTH_NUMBERS)
            or not isinstance(raw["levels"], list) or len(raw["levels"]) > 256):
        raise MT5GatewayError("PROTOCOL_ERROR", "Invalid original MT5 depth")
    for level in raw["levels"]:
        if (not isinstance(level, dict) or level.keys() != {"type", "price", "volume", "volume_real"}
                or type(level["type"]) is not int or level["type"] not in (1, 2, 3, 4)
                or type(level["volume"]) is not int or not 0 <= level["volume"] < 2**63
                or any(not isinstance(level[key], str) or not WIRE_PRICE.fullmatch(level[key])
                       for key in ("price", "volume_real"))
                or level["type"] in (1, 2) and not Decimal(level["price"])):
            raise MT5GatewayError("PROTOCOL_ERROR", "Invalid native MT5 depth level")


def snapshot(raw, instrument_id, depth):
    _validate(raw, instrument_id.symbol.value)
    sides = {1: {}, 2: {}}
    for level in raw["levels"]:
        if level["type"] not in sides:
            continue  # Market buy/sell prints are not resting depth.
        size = Decimal(level["volume_real"]) or Decimal(level["volume"])
        if size:
            side = sides[level["type"]]
            price = Decimal(level["price"])
            side[price] = side.get(price, Decimal(0)) + size

    def book_orders(levels, side):
        items = sorted(levels.items(), reverse=side == OrderSide.BUY)
        orders = []
        for price, size in items[:depth]:
            px, qty = Price.from_str(format(price, "f")), Quantity.from_str(format(size, "f"))
            if px.as_decimal() != price or qty.as_decimal() != size:
                raise MT5GatewayError("PROTOCOL_ERROR", "MT5 depth is outside exact Nautilus precision")
            orders.append(BookOrder(side, px, qty, 0))
        return orders

    try:
        bids, asks = book_orders(sides[2], OrderSide.BUY), book_orders(sides[1], OrderSide.SELL)
    except (OverflowError, ValueError) as error:
        raise MT5GatewayError("PROTOCOL_ERROR", "MT5 depth is outside Nautilus price or size range") from error
    sequence, received = raw["sequence"], raw["gateway_received_ns"]
    book = OrderBookDepth(instrument_id, bids, asks, [0] * len(bids), [0] * len(asks),
                          _FLAGS, sequence, 0, received)
    fields = dict(source_session=raw["session"], source_sequence=sequence, status="ok")
    if not bids or not asks:
        fields.update(status="empty", reason="no resting depth levels on one or both sides")
    meta = ObservationMetadata("depth", (str(instrument_id),), 0, received, fields, {})
    return meta.as_nautilus_data(), book
