"""MT5 official daily records for the TradeLearn ``broker_daily`` log record.

Read-only: ``deals`` history of the window through the gateway the execution client already holds (a range may be
up to 31 days; windows beyond one day are paged). The protocol and result shapes are ``tl_store.settlement``; this module
only classifies MT5 deals. ``MT5ExecutionClient.daily_settlement`` composes it with the official reconciliation reports.
The adapter only returns official facts; TradeLearn writes the record.
Non-trading deals become ``broker_flows`` items (kind is the closed set of the log format); anything that cannot be
classified is ``unclassified``, never dropped and never guessed as a deposit or withdrawal.
"""
from decimal import Decimal

from .gateway import MT5GatewayError

PAGE_SECONDS = 86400

# MT5 ENUM_DEAL_TYPE. The classes follow the strategy runtime's existing account-flow rules
# (account-flow monitor: BALANCE and CREDIT are external cash flows, CHARGE/COMMISSION*/INTEREST/DIVIDEND*/TAX and the
# canceled-trade reversals are performance items, CORRECTION and BONUS stay unclassified): one rule set, not a second.
BUY, SELL = 0, 1
EXTERNAL_TYPES = {2, 3}  # sign decides deposit / withdrawal; native_type keeps BALANCE vs CREDIT
_PERFORMANCE_KIND = {4: "fee", 7: "fee", 8: "fee", 9: "fee", 10: "fee", 11: "fee", 12: "interest",
                     13: "correction", 14: "correction", 15: "dividend", 16: "dividend", 17: "tax"}
_TRADE_TYPES = {BUY, SELL}


def _dec(value):
    return Decimal(str(value))


def classify_flow(deal):
    """One non-trading MT5 deal -> a ``broker_flows`` item, or ``None`` for trading deals."""
    deal_type = deal.get("type")
    if type(deal_type) is not int:
        raise ValueError("MT5 deal without a native type")
    if deal_type in _TRADE_TYPES:
        return None
    # Non-trading deals move money in ``profit``; fee-like deals may carry it in commission/fee/swap.
    amount = sum((_dec(deal.get(key, 0)) for key in ("profit", "commission", "fee", "swap")), Decimal(0))
    if deal_type in EXTERNAL_TYPES:
        kind = "deposit" if amount > 0 else "withdrawal" if amount < 0 else "unclassified"
    else:
        kind = _PERFORMANCE_KIND.get(deal_type, "unclassified")  # CORRECTION, BONUS and unknown types

    return {"id": str(deal["ticket"]), "at_ns": int(deal["time_msc"]) * 1_000_000, "kind": kind,
            "amount": format(amount, "f"), "native_type": f"deal_type_{deal_type}"}


def build_flows(deals, *, ccy):
    """All non-trading deals in a window. Duplicate tickets (page overlap) collapse; same ticket with other content is an error."""
    seen, flows = {}, []
    for deal in deals:
        item = classify_flow(deal)
        if item is None:
            continue
        if item["id"] in seen:
            if seen[item["id"]] != item:
                raise ValueError("MT5 deal ticket repeated with different content")
            continue
        seen[item["id"]] = item
        flows.append({**item, "ccy": ccy})
    return sorted(flows, key=lambda f: (f["at_ns"], f["id"]))


def trading_deals(deals):
    """Trading deals de-duplicated by ticket, in time order (input of the FillReport mapping)."""
    unique = {}
    for deal in deals:
        if deal.get("type") in _TRADE_TYPES:
            ticket = int(deal["ticket"])
            if ticket in unique and unique[ticket] != deal:
                raise ValueError("MT5 deal ticket repeated with different content")
            unique[ticket] = deal
    return sorted(unique.values(), key=lambda d: (d["time_msc"], d["ticket"]))


_ENTRY = {0: "open", 1: "close", 3: "close"}  # ENUM_DEAL_ENTRY: IN, OUT, OUT_BY; INOUT (2) and unknown stay "other"


def summarize_deals(deals, units_of):
    """Day totals of the trading deals (``tl_store.settlement.summarize_fills``): quantity in units
    (``units_of(symbol, lots)``), notional = units x price, and the broker's own commission/fee/swap/profit. Each deal is
    counted once (page overlap collapses; the same ticket with other content is an error)."""
    from ..settlement import summarize_fills

    rows = []
    for deal in trading_deals(deals):
        units = _dec(units_of(deal["symbol"], deal["volume"]))
        rows.append({"quantity": units, "notional": units * _dec(deal["price"]),
                     "commission": _dec(deal["commission"]), "fee": _dec(deal["fee"]), "swap": _dec(deal["swap"]),
                     "profit": _dec(deal["profit"]), "entry": _ENTRY.get(deal.get("entry"), "other")})
    return summarize_fills(rows)


async def _page(gateway, start_s, end_s):
    """One ``deals`` page of ``[start_s, end_s)``; a page the gateway refuses as too large (a 1 s strategy trades
    thousands of times a day) is halved until it fits. A single second that is still too large is an error."""
    try:
        page = await gateway.request("deals", {"start": start_s, "end": end_s})
    except MT5GatewayError as error:
        if error.code != "RESPONSE_TOO_LARGE" or end_s - start_s <= 1:
            raise
        middle = start_s + (end_s - start_s) // 2
        return await _page(gateway, start_s, middle) + await _page(gateway, middle, end_s)
    if not isinstance(page, list):
        raise ValueError("MT5 deals page is not a list")
    return page


async def fetch_window(gateway, start_s, end_s):
    """Raw deals of ``[start_s, end_s)`` via consecutive one-day ``deals`` pages (halved when the gateway answers
    ``RESPONSE_TOO_LARGE``). Raises on any other page failure (the caller then marks the record incomplete instead of
    writing partial flows)."""
    rows, cursor = [], int(start_s)
    while cursor < end_s:
        page_end = min(cursor + PAGE_SECONDS, int(end_s))
        rows.extend(await _page(gateway, cursor, page_end))
        cursor = page_end
    return rows


async def window_flows(request, window, *, ccy):
    """Classified non-trading deals of ``window`` (raises on any page failure; the caller turns that into 'not obtained')."""
    start_s = window.from_ns // 10**9
    end_s = (window.to_ns + 10**9 - 1) // 10**9
    deals = await fetch_window(_Gateway(request), start_s, end_s)
    return tuple(build_flows(deals, ccy=ccy))


class _Gateway:
    def __init__(self, request):
        self.request = request
