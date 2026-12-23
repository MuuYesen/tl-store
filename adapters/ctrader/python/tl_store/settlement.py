"""Broker-agnostic daily settlement capability (``broker_daily`` source), 通用交易日志规范#broker-daily-20261219.

Protocol name: ``daily_settlement``. An execution client (any broker adapter) that exposes
``async daily_settlement(window) -> DailySettlement`` is a source; TradeLearn calls it at the session close sample and
writes the ``broker_daily`` record, and writes nothing (and reports no error) for clients without it. TradeLearn
depends only on this protocol, never on a broker name. The adapter returns official facts; it never writes the log.

Shapes (Nautilus objects, serialized by TradeLearn with ``to_dict``):

* ``fills``: either ``tuple[FillReport]`` (the window's official fills, commission in ``commission``; TradeLearn
  summarizes them) or a ready **summary** ``dict`` built with :func:`summarize_fills` when the broker's own records carry
  what ``FillReport`` cannot (MT5: entry in/out, profit, swap, fee). The log never stores individual fills here: a
  1-second strategy trades thousands of times a day and the day record is a total, not a copy of the fills.
* ``positions``: ``tuple[PositionStatusReport]`` -- open positions at the sampling instant (an empty tuple is flat).
* ``account``: ``AccountState`` at the sampling instant.
* ``flows``: ``tuple[dict]`` -- non-trading cash movements, Nautilus has no standard object: each
  ``{"id", "at_ns", "kind", "amount", "ccy", "native_type"}`` with ``kind`` in :data:`FLOW_KINDS`, ``amount`` a decimal
  string (deposit positive, withdrawal negative). Anything that cannot be classified is ``unclassified``.

Each part is independent. ``None`` means "not obtained" (never an empty tuple standing in for unknown); the matching
``complete`` flag is then ``False`` (``complete`` says only that the part was fetched completely, not that every field
exists: a summary simply omits a field the broker does not have) and ``error`` carries the reason of the first failure. Failure or timeout never
raises out of ``daily_settlement`` (only cancellation propagates): the close sample must not be blocked.
"""
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

FLOW_KINDS = frozenset({"deposit", "withdrawal", "interest", "swap", "fee", "dividend", "tax", "correction",
                        "bonus", "unclassified"})
MAX_WINDOW_NS = 31 * 86_400 * 10**9


@dataclass(frozen=True)
class SettlementWindow:
    """UTC ``[from_ns, to_ns)`` the settlement must cover (the adapter's own history query bounds)."""
    from_ns: int
    to_ns: int

    def __post_init__(self):
        if (type(self.from_ns) is not int or type(self.to_ns) is not int
                or not 0 <= self.from_ns < self.to_ns or self.to_ns - self.from_ns > MAX_WINDOW_NS):
            raise ValueError("settlement window must be at most 31 days of ordered UTC nanoseconds")


@dataclass(frozen=True)
class DailySettlement:
    fills: tuple | None = None
    positions: tuple | None = None
    account: object | None = None
    flows: tuple | None = None
    error: str | None = None

    @property
    def complete(self):
        """The ``broker_daily.p.complete`` flags."""
        return {"fills": self.fills is not None, "positions": self.positions is not None,
                "flows": self.flows is not None}


@runtime_checkable
class DailySettlementSource(Protocol):
    async def daily_settlement(self, window: SettlementWindow) -> DailySettlement: ...


def validate_flows(flows):
    for flow in flows:
        if (set(flow) != {"id", "at_ns", "kind", "amount", "ccy", "native_type"} or flow["kind"] not in FLOW_KINDS
                or type(flow["at_ns"]) is not int or not isinstance(flow["amount"], str)):
            raise ValueError("invalid broker flow item")
    return tuple(flows)


async def collect(*, reports, flows, account):
    """Run the three independent parts; a failing part is ``None`` and the first failure is reported in ``error``.

    ``reports`` -> ``(fills, positions)``; ``flows`` -> flow items; ``account`` -> ``AccountState``. All are awaitables
    factories (zero-argument async callables) so a failure in one never prevents the others.
    """
    errors, fills, positions, state, items = [], None, None, None, None

    async def attempt(name, call):
        try:
            return await call()
        except Exception as error:  # includes TimeoutError and gateway errors; cancellation propagates
            errors.append(f"{name}: {type(error).__name__}: {error}")
            return None

    pair = await attempt("reports", reports)
    if pair is not None:
        fills = pair[0] if isinstance(pair[0], dict) else tuple(pair[0])
        positions = tuple(pair[1])
    state = await attempt("account", account)
    raw = await attempt("flows", flows)
    if raw is not None:
        try:
            items = validate_flows(raw)
        except ValueError as error:
            errors.append(f"flows: {error}")
    return DailySettlement(fills, positions, state, items, "; ".join(errors) or None)


_AMOUNTS = ("quantity", "notional", "commission", "fee", "swap", "profit")


def summarize_fills(rows):
    """Day totals of fills: ``{"count", "total": {...}, "open": {...}, "close": {...}, "other": {...}}``.

    ``rows``: dicts with ``quantity`` and ``notional`` (Decimal, units x price x multiplier), optionally ``commission``,
    ``fee``, ``swap``, ``profit`` (Decimal) and ``entry`` (``"open"``/``"close"``/``"other"``). A field is written only
    if every row of the group has it (never a partial sum that looks complete); the open/close split only if every row
    names its entry. Amounts are decimal strings.
    """
    rows = list(rows)
    out = {"count": len(rows), "total": _totals(rows)}
    if rows and all(row.get("entry") in ("open", "close", "other") for row in rows):
        for entry in ("open", "close", "other"):
            group = [row for row in rows if row["entry"] == entry]
            if group:
                out[entry] = {"count": len(group), **_totals(group)}
    return out


def _totals(rows):
    from decimal import Decimal
    totals = {}
    for key in _AMOUNTS:
        if rows and all(row.get(key) is not None for row in rows):
            totals[key] = format(sum((Decimal(row[key]) for row in rows), Decimal(0)), "f")
    return totals
