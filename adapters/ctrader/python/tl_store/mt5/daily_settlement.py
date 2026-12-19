"""MT5 official daily records for the TradeLearn ``broker_daily`` log record.

Read-only: ``deals`` history of the window on the account's own gateway endpoint (a range may be up to 31 days;
the unprojected rows keep trading deals, unlike the Collector's account-flow scope). Windows beyond one day are paged. The adapter only returns official facts; TradeLearn writes the record.
Non-trading deals become ``broker_flows`` items (kind is the closed set of the log format); anything that cannot be
classified is ``unclassified``, never dropped and never guessed as a deposit or withdrawal.
"""
from decimal import Decimal

PAGE_SECONDS = 86400

# MT5 ENUM_DEAL_TYPE
BUY, SELL = 0, 1
_KIND = {
    2: None,  # BALANCE: sign decides deposit / withdrawal
    3: "unclassified",  # CREDIT: broker credit changes equity without cash; not guessed
    4: "fee", 5: "correction", 6: "bonus",
    7: "fee", 8: "fee", 9: "fee", 10: "fee", 11: "fee",  # COMMISSION*
    12: "interest", 15: "dividend", 16: "dividend", 17: "tax",
}
_TRADE_TYPES = {BUY, SELL, 13, 14}  # 13/14: canceled BUY/SELL, still trading records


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
    kind = _KIND.get(deal_type, "unclassified")
    if deal_type == 2:
        kind = "deposit" if amount > 0 else "withdrawal" if amount < 0 else "unclassified"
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
            unique[int(deal["ticket"])] = deal
    return sorted(unique.values(), key=lambda d: (d["time_msc"], d["ticket"]))


async def fetch_window(gateway, start_s, end_s):
    """Raw deals of ``[start_s, end_s)`` via consecutive one-day ``deals`` pages. Raises on any page failure
    (the caller then marks the record incomplete instead of writing partial flows)."""
    rows, cursor = [], int(start_s)
    while cursor < end_s:
        page_end = min(cursor + PAGE_SECONDS, int(end_s))
        page = await gateway.request("deals", {"start": cursor, "end": page_end})
        if not isinstance(page, list):
            raise ValueError("MT5 deals page is not a list")
        rows.extend(page)
        cursor = page_end
    return rows


async def daily_settlement(gateway, start_s, end_s, *, ccy):
    """Official deals of the window as ``{"fills": [...], "flows": [...], "complete": {...}}``.

    ``fills`` are raw trading deals for TradeLearn's FillReport mapping. A failed page leaves ``complete`` false
    for both fills and flows (partial history proves nothing); ``error`` carries the reason.
    """
    try:
        deals = await fetch_window(gateway, start_s, end_s)
        flows = build_flows(deals, ccy=ccy)
    except Exception as error:  # incomplete evidence is a state, not a crash of the close sample
        return {"fills": [], "flows": [], "complete": {"fills": False, "flows": False}, "error": repr(error)}
    return {"fills": trading_deals(deals), "flows": flows, "complete": {"fills": True, "flows": True}}
