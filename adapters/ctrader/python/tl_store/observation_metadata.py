"""Broker-neutral facts that NautilusTrader's built-in data objects cannot carry."""

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import re
from types import MappingProxyType
from typing import Mapping

from nautilus_trader.model import CustomData, DataType

_TYPE = DataType("LeafQuantObservationMetadataV1")

# References use the related Nautilus identifiers, never transport-specific keys.
# Instrument observations use the instrument id and, when applicable, bar type.
# Execution observations use account id followed by venue position/order/trade id.
_DECIMALS = {
    "account": {"balance", "equity", "margin_used", "margin_free", "unrealized_pnl", "leverage"},
    "position": {"price_current", "unrealized_pnl", "stop_loss", "take_profit", "contract_size"},
    "order": {"volume_remaining", "stop_loss", "take_profit"},
    "fill": {"fee", "realized_pnl", "commission", "swap", "contract_size"},
}
_TEXT = {
    "quote": {"source_session"},
    "depth": {"status", "reason", "source_session"},
    "bar": {"trading_day", "volume_kind"},
    "session": {"trading_day", "timezone", "day_boundary_rule", "bar_anchor"},
    "fill": {"entry"},
    "order": {"order_type"},
    "account": {"scope", "orders_unavailable", "order_history_unavailable", "deals_unavailable"},
    "history": {"status", "reason"},
    "gap": {"previous_session", "next_session", "stream"},
    "disconnected": {"reason", "stream"},
}
_TIMES = {
    "quote": {"source_utc_ns", "source_sequence", "source_wall_time_ns", "source_copy_us", "source_emit_us"},
    "depth": {"source_utc_ns", "source_sequence"},
    "bar": {"open_utc_ns"},
    "session": {"daily_open_utc_ns", "daily_close_utc_ns"},
    "position": {"opened_utc_ns"},
    "account": {"coverage_from_utc_ns", "coverage_to_utc_ns"},
    "history": {"next_before_utc_ns"},
    "gap": {"missing_from", "missing_to"},
}
_FLAGS = {
    "quote": {"decision_ready"},
    "depth": {"complete"},
    "bar": {"closed"},
    "account": {"more_orders", "more_order_history", "more_deals", "positions_complete", "orders_complete",
                "funds_complete", "deals_complete", "order_history_complete"},
    "history": {"complete"},
}
_KINDS = _DECIMALS.keys() | _TEXT.keys() | _TIMES.keys() | _FLAGS.keys()
_DECIMAL = re.compile(r"-?[0-9]+(?:\.[0-9]+)?\Z")


def _bounded_text(value, limit):
    return isinstance(value, str) and 0 < len(value) <= limit and all(char.isprintable() for char in value)


def _unsigned(value):
    return type(value) is int and 0 <= value < 2**64


@dataclass(frozen=True)
class ObservationMetadata:
    """Versioned supplement keyed by the associated instrument or execution fact.

    Timestamps are UTC nanoseconds. Money and prices preserve source precision and
    sign. An explicit null must carry its source's reason in `missing`.
    """

    kind: str
    reference: tuple[str, ...]
    ts_event: int
    ts_init: int
    fields: Mapping[str, Decimal | str | int | bool | None]
    missing: Mapping[str, str]

    def __post_init__(self):
        if (self.kind not in _KINDS or not isinstance(self.reference, tuple)
                or not 1 <= len(self.reference) <= 3
                or not all(_bounded_text(part, 256) for part in self.reference)
                or not _unsigned(self.ts_event) or not _unsigned(self.ts_init)):
            raise ValueError("Invalid observation metadata identity or timestamp")
        fields = dict(self.fields)
        missing = dict(self.missing)
        if missing.keys() != {key for key, value in fields.items() if value is None} or not all(
            _bounded_text(reason, 128) for reason in missing.values()
        ):
            raise ValueError("Missing observation values require an explicit reason")

        for key, value in fields.items():
            if key in _DECIMALS.get(self.kind, ()):
                if isinstance(value, Decimal):
                    value = format(value, "f") if value.is_finite() and abs(value.adjusted()) <= 100 else ""
                if value is not None:
                    if not isinstance(value, str) or len(value) > 128 or not _DECIMAL.fullmatch(value):
                        raise ValueError(f"Invalid exact decimal observation field {key}")
                    try:
                        value = Decimal(value)
                    except InvalidOperation as error:
                        raise ValueError(f"Invalid exact decimal observation field {key}") from error
                fields[key] = value
            elif key in _TEXT.get(self.kind, ()):
                if value is not None and not _bounded_text(value, 128):
                    raise ValueError(f"Invalid text observation field {key}")
            elif key in _TIMES.get(self.kind, ()):
                if value is not None and not _unsigned(value):
                    raise ValueError(f"Invalid unsigned observation field {key}")
            elif key in _FLAGS.get(self.kind, ()):
                if value is not None and type(value) is not bool:
                    raise ValueError(f"Invalid boolean observation field {key}")
            else:
                raise ValueError(f"Unknown observation field {key}")
        object.__setattr__(self, "fields", MappingProxyType(fields))
        object.__setattr__(self, "missing", MappingProxyType(missing))

    def to_dict(self):
        return {
            "kind": self.kind,
            "reference": list(self.reference),
            "ts_event": self.ts_event,
            "ts_init": self.ts_init,
            "fields": {
                key: format(value, "f") if isinstance(value, Decimal) else value
                for key, value in self.fields.items()
            },
            "missing": dict(self.missing),
        }

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, Mapping) or set(value) != {
            "kind", "reference", "ts_event", "ts_init", "fields", "missing"
        } or not isinstance(value["reference"], list):
            raise ValueError("Invalid observation metadata")
        return cls(
            value["kind"], tuple(value["reference"]), value["ts_event"], value["ts_init"],
            value["fields"], value["missing"],
        )

    def as_nautilus_data(self):
        return CustomData(_TYPE, self)

    @classmethod
    def from_nautilus_data(cls, value):
        if not isinstance(value, CustomData) or value.data_type != _TYPE or not isinstance(value.data, cls):
            raise ValueError("Expected LeafQuant observation metadata")
        return value.data
