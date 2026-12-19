"""cTrader official cash-flow history for the ``broker_daily`` record (flows part of ``tl_store.settlement``).

Read-only ``cash_flows`` request (Open API ``ProtoOACashFlowHistoryListReq``; history paging is at most one week).
Classes follow the platform's existing cTrader balance-operation table (``ctrader_native_balance_operation_type.v1``):
deposit/withdraw style operations are external flows with a fixed direction, the performance operations are not,
and an operation in neither set is ``unclassified`` (it blocks the "no external flow" proof, never guessed).

Wire shape (Open API JSON, ``depositWithdraw`` rows): ``operationType``, ``balanceHistoryId``, ``delta`` (integer in
``10**-moneyDigits`` account-currency units), ``changeBalanceTimestamp`` (ms), optional per-row ``moneyDigits``.
**Unverified on a live Demo account**: any missing/ill-typed key raises ``ValueError``, so the flows part becomes
"not obtained" (``complete.flows`` false) instead of a guess; confirm the shape on the first Demo run.
"""
from decimal import Decimal

WEEK_MS = 7 * 86_400_000
# Same table as the Batcher's cTrader classification (monitor_core native_daily_provider), one rule set.
EXTERNAL_DIRECTION = {0: 1, 1: -1, 30: -1, 31: 1, 32: -1, 33: 1, 36: 1, 37: -1}
PERFORMANCE_OPERATIONS = frozenset((*range(3, 19), 21, 22, 27, 28, 29, 34, 35))


def _int(row, key):
    value = row.get(key)
    if type(value) is not int:
        raise ValueError(f"cTrader cash flow row without integer {key}")
    return value


def classify_row(row, *, money_digits, ccy):
    """One ``depositWithdraw`` row -> ``broker_flows`` item."""
    operation = _int(row, "operationType")
    identity = _int(row, "balanceHistoryId")
    at_ms = _int(row, "changeBalanceTimestamp")
    digits = row.get("moneyDigits", money_digits)
    if type(digits) is not int or not 0 <= digits <= 8:
        raise ValueError("cTrader money digits required")
    amount = Decimal(_int(row, "delta")).scaleb(-digits)
    if operation in EXTERNAL_DIRECTION:
        signed = abs(amount) * EXTERNAL_DIRECTION[operation]
        kind = "deposit" if signed > 0 else "withdrawal" if signed < 0 else "unclassified"
        amount = signed
    elif operation in PERFORMANCE_OPERATIONS:
        kind = "fee"  # performance item (commission, swap, dividend, ...): inside economic PnL, not an external flow
    else:
        kind = "unclassified"
    return {"id": str(identity), "at_ns": at_ms * 1_000_000, "kind": kind, "amount": format(amount, "f"),
            "ccy": ccy, "native_type": f"balance_operation_{operation}"}


def build_flows(rows, *, money_digits, ccy):
    """All rows of a window; the same id with different content is an error, an exact repeat collapses."""
    seen, flows = {}, []
    for row in rows:
        item = classify_row(row, money_digits=money_digits, ccy=ccy)
        if item["id"] in seen:
            if seen[item["id"]] != item:
                raise ValueError("cTrader balance history id repeated with different content")
            continue
        seen[item["id"]] = item
        flows.append(item)
    return sorted(flows, key=lambda f: (f["at_ns"], f["id"]))


async def window_flows(request, window, *, money_digits, ccy):
    """Classified flows of ``window`` through week-sized ``cash_flows`` pages; any page failure raises."""
    start_ms, end_ms = window.from_ns // 1_000_000, (window.to_ns + 999_999) // 1_000_000
    rows, cursor = [], start_ms
    while cursor < end_ms:
        page_end = min(cursor + WEEK_MS - 1, end_ms - 1)
        reply = await request("cash_flows", {"fromTimestamp": cursor, "toTimestamp": page_end})
        page = reply.get("depositWithdraw", []) if isinstance(reply, dict) else None
        if not isinstance(page, list):
            raise ValueError("cTrader cash flow reply is not a list")
        rows.extend(page)
        cursor = page_end + 1
    return tuple(build_flows(rows, money_digits=money_digits, ccy=ccy))
