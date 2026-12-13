"""Validated account facts for the standard read-only MT5 execution client."""

import asyncio
from decimal import Decimal, InvalidOperation
import os
import re
import stat
import time

from .broker_calendar import clock_candidates, offset_at_utc
from .gateway import MT5Gateway, MT5GatewayError


WALLET = ("balance", "equity", "margin", "margin_free", "profit")
CURRENCY = re.compile(r"[A-Z]{3}", re.ASCII)
CFD_MODES = {2, 3, 4}
CLOCK_SERVER = "ICMarketsSC-Demo"
HISTORY_SECONDS = 7 * 86400
# HistorySelect runs on the terminal's single thread: read it rarely, in small windows, one request at a time,
# and back off as soon as the terminal answers slowly.
HISTORY_INTERVAL = 30       # seconds between history reads (steady state)
HISTORY_WINDOW = 3600       # seconds covered by one backfill request
BACKFILL_WINDOWS = 2        # older windows read per cycle until the seven days or the display limit are covered
RECENT_OVERLAP = 120        # the recent read starts this far before the previous one ended
REQUEST_TIMEOUT = 3.0       # seconds one history request may take
SLOW_REQUEST = 1.5          # an average request slower than this doubles the interval
BACKOFF_MAX = 300
CACHE_ROWS = 800
# Newest rows first; truncation is reported through "more", never hidden.
LIMITS = {"orders": 100, "history": 200, "deals": 200}
SECTION_ERRORS = {"orders": "MT5 当前挂单读取失败", "history": "MT5 委托历史读取失败", "executions": "MT5 成交记录读取失败"}
CLOCK_ERROR = "MT5 服务器时钟未核验，历史未读取"
PAUSED = "MT5 委托历史与成交读取已暂停（保护终端）"
HISTORY_MODES = ("off", "incremental")


def decimal_value(raw):
    if type(raw) not in (int, float, str) or len(str(raw)) > 64:
        raise ValueError("Invalid MT5 amount")
    try:
        result = Decimal(str(raw))
    except InvalidOperation:
        raise ValueError("Invalid MT5 amount") from None
    if not result.is_finite() or abs(result) >= Decimal("1e20") or abs(result.as_tuple().exponent) > 30:
        raise ValueError("Unbounded MT5 amount")
    return result


def opaque_id(value):
    if type(value) is not int or not 0 < value < 2**64:
        raise ValueError("Invalid native MT5 position identifier")
    return str(value)


def native_milliseconds(value):
    if value is None or (type(value) is int and value == 0):
        return None
    if type(value) is not int or not 0 < value < 2**53:
        raise ValueError("Invalid original MT5 timestamp")
    return value


def raw_time(row):
    """Broker wall-clock milliseconds a cached history row is ordered and aged by."""
    for field in ("time_msc", "time_done_msc", "time_setup_msc"):
        if type(row.get(field)) is int and row[field] > 0:
            return row[field]
    return 0


def utc_milliseconds(wall_ms):
    """Broker wall-clock milliseconds to UTC; None when the instant is absent or ambiguous."""
    wall_ms = native_milliseconds(wall_ms)
    if wall_ms is None:
        return None
    candidates = clock_candidates(wall_ms // 1000)
    return wall_ms - candidates[0][1] * 1000 if len(candidates) == 1 else None


def read_history_mode(path):
    """The operator's history switch: only the exact text ``incremental`` in a private regular file turns it on.

    A missing, unreadable, foreign, oversized or any other content means ``off``; the file is read on every
    snapshot, so changing it needs neither an image nor a restart.
    """
    try:
        meta = os.lstat(path)
        if not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.getuid() or meta.st_size > 32 or meta.st_mode & 0o022:
            return "off"
        with open(path, "rb") as handle:
            return "incremental" if handle.read(33).strip() == b"incremental" else "off"
    except OSError:
        return "off"


class AccountObservations:
    def __init__(self, options, *, max_positions=2048, timeout=15, monotonic=time.monotonic, wall=time.time,
                 history_mode=lambda: "off"):
        if not options.profile.demo or len(options.profile.symbols) != 1:
            raise ValueError("An exact single-symbol MT5 Demo account scope is required")
        if type(max_positions) is not int or not 1 <= max_positions <= 2048 or not 0 < timeout <= 15:
            raise ValueError("Bounded MT5 account observation is required")
        self.options = options
        self.symbol, = options.profile.symbols
        self.max_positions = max_positions
        self._monotonic, self._wall, self._mode = monotonic, wall, history_mode
        self._active_mode = "off"
        self._rows = {"history_orders": {}, "deals": {}}   # ticket -> raw row, newest windows first filled
        self._reached = self._read_to = None                # UTC seconds: oldest fully read / end of the last read
        self._due, self._interval, self._failed = 0.0, HISTORY_INTERVAL, False
        self.timeout = timeout
        self._next_history_start = 0.0
        self._history_lock = asyncio.Lock()

    def _currency(self, account):
        profile = self.options.profile
        currency = account.get("currency")
        if (type(account.get("login")) is not int or account["login"] != profile.login
                or account.get("server") != profile.server or type(account.get("trade_mode")) is not int
                or account["trade_mode"] != 0 or not isinstance(currency, str) or not CURRENCY.fullmatch(currency)):
            raise MT5GatewayError("ACCOUNT_MISMATCH", "Unexpected MT5 account, currency or environment")
        return currency

    async def snapshot(self):
        errors = {}
        orders = history = deals = coverage = None
        async with asyncio.timeout(self.timeout), MT5Gateway(
            self.options.profile, self.options.token, readonly=True, timeout=self.options.timeout
        ) as gateway:
            currency = self._currency(gateway.account)
            if currency != self.options.currency:
                raise MT5GatewayError("ACCOUNT_MISMATCH", "Unexpected registered MT5 account currency")
            contract = gateway.instruments[self.symbol]
            positions = await gateway.request("positions", {"symbol": self.symbol})
            if not isinstance(positions, list) or any(not isinstance(row, dict) for row in positions):
                raise MT5GatewayError("PROTOCOL_ERROR", "Invalid positions response")
            clocked = self.options.profile.server == CLOCK_SERVER
            if clocked:
                try:
                    orders = await gateway.request("orders", {"symbol": self.symbol})
                except MT5GatewayError:
                    errors["orders"] = SECTION_ERRORS["orders"]
                end = int(self._wall())
                mode = self._mode()
                if mode != self._active_mode:
                    self._reset_history()  # switching starts from nothing: no stale cache, a fresh first cycle
                    self._active_mode = mode
                if mode != "incremental":
                    errors["history"] = errors["executions"] = PAUSED
                else:
                    try:
                        await self._read_history(gateway, end)
                    except MT5GatewayError:
                        pass
                if mode != "incremental":
                    pass
                elif self._read_to is None:
                    errors["history"] = SECTION_ERRORS["history"]
                    errors["executions"] = SECTION_ERRORS["executions"]
                else:
                    history, deals = list(self._rows["history_orders"].values()), list(self._rows["deals"].values())
                    coverage = {"from_ms": self._reached * 1000, "to_ms": self._read_to * 1000}
            else:
                errors = {"orders": CLOCK_ERROR, "history": CLOCK_ERROR, "executions": CLOCK_ERROR}
            account = await gateway.request("account")
            if self._currency(account) != currency:
                raise MT5GatewayError("ACCOUNT_MISMATCH", "MT5 currency changed during account capture")
            captured_ns = time.time_ns()
        try:
            wallet = {field: decimal_value(account[field]) for field in WALLET}
            if wallet["margin"] < 0 or len(positions) > self.max_positions:
                raise ValueError("MT5 snapshot exceeds its bounds")
            projected = self._positions(positions, contract, currency)
            more = {"orders": False, "history": False, "executions": False}
            if orders is not None:
                orders, more["orders"] = self._limited(self._orders(orders, pending=True), "orders")
            if history is not None:
                history, more["history"] = self._limited(self._orders(history, pending=False), "history")
                deals, more["executions"] = self._limited(self._deals(deals, contract, currency), "deals")
                # Rows beyond the display limit are not shown, so nothing older than the oldest shown row is proven.
                for rows, section in ((history, "history"), (deals, "executions")):
                    if more[section]:
                        shown = [row["time_msc"] for row in rows if row["time_msc"]]
                        coverage["from_ms"] = max(coverage["from_ms"], min(shown, default=coverage["to_ms"]))
        except (KeyError, TypeError, ValueError, ArithmeticError):
            raise MT5GatewayError("PROTOCOL_ERROR", "MT5 returned malformed account or position facts") from None
        return {
            "account": {"currency": currency, **wallet},
            "contract": contract,
            "positions": projected,
            "orders": orders, "history": history, "deals": deals,
            "referencePrice": None, "coverage": coverage, "more": more,
            "observation": {"observed_utc_ns": captured_ns, "symbol": self.symbol},
            "errors": errors,
        }

    def _reset_history(self):
        self._rows = {"history_orders": {}, "deals": {}}
        self._reached = self._read_to = None
        self._due, self._interval, self._failed = 0.0, HISTORY_INTERVAL, False

    async def _read(self, gateway, op, lower, upper):
        async with self._history_lock:
            await asyncio.sleep(max(0.0, self._next_history_start - self._monotonic()))
            self._next_history_start = self._monotonic() + 0.250
            params = {"symbol": self.symbol, "start": lower + offset_at_utc(lower), "end": upper + offset_at_utc(upper)}
            rows = await asyncio.wait_for(gateway.request(op, params), REQUEST_TIMEOUT)
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise MT5GatewayError("PROTOCOL_ERROR", "MT5 history did not return rows")
        self._rows[op].update({row.get("ticket"): row for row in rows if row.get("symbol") == self.symbol})

    async def _read_history(self, gateway, end):
        """One bounded history cycle, at most every HISTORY_INTERVAL seconds, newest data first.

        The first cycle reads the latest hour; later cycles read only what is new (with an overlap, de-duplicated by
        ticket) plus up to BACKFILL_WINDOWS older hours until seven days or the display limit are covered. A slow or
        failed answer lengthens the interval; the cache keeps serving the snapshots in between.
        """
        now = self._monotonic()
        if now < self._due:
            return
        start = end - HISTORY_SECONDS
        windows = []
        if self._read_to is None:
            windows.append((max(end - HISTORY_WINDOW, start), end))
        else:
            windows.append((max(self._read_to - RECENT_OVERLAP, start), end))
        reached = windows[0][0] if self._reached is None else self._reached
        filled = all(len(rows) > max(LIMITS["history"], LIMITS["deals"]) for rows in self._rows.values())
        while not filled and reached > start and len(windows) < 1 + BACKFILL_WINDOWS:
            lower = max(reached - HISTORY_WINDOW, start)
            windows.append((lower, reached))
            reached = lower
        began, requests = self._monotonic(), 0
        try:
            for lower, upper in windows:
                for op in self._rows:
                    await self._read(gateway, op, lower, upper)
                    requests += 1
        except (MT5GatewayError, TimeoutError):
            self._failed = True
            self._interval = min(self._interval * 2, BACKOFF_MAX)
            self._due = self._monotonic() + self._interval
            raise MT5GatewayError("BACKEND_ERROR", "MT5 history read failed or was too slow") from None
        self._failed = False
        self._read_to = end
        self._reached = reached if self._reached is None else min(self._reached, reached)
        slow = (self._monotonic() - began) / max(requests, 1) > SLOW_REQUEST
        self._interval = min(self._interval * 2, BACKOFF_MAX) if slow else HISTORY_INTERVAL
        self._due = self._monotonic() + self._interval
        horizon = end - HISTORY_SECONDS
        for rows in self._rows.values():
            for ticket in [t for t, row in rows.items() if raw_time(row) // 1000 < horizon]:
                del rows[ticket]
            if len(rows) > CACHE_ROWS:
                keep = sorted(rows.items(), key=lambda kv: raw_time(kv[1]), reverse=True)[:CACHE_ROWS]
                rows.clear()
                rows.update(keep)

    @staticmethod
    def _limited(rows, section):
        rows.sort(key=lambda row: row["time_msc"] or 0, reverse=True)
        limit = LIMITS[section]
        return rows[:limit], len(rows) > limit

    def _orders(self, rows, *, pending):
        result, seen = [], set()
        for row in rows:
            ticket = opaque_id(row["ticket"])
            if ticket in seen and not pending:
                continue  # chunk boundaries read the same instant twice
            if (ticket in seen or row["symbol"] != self.symbol or type(row["type"]) is not int
                    or not 0 <= row["type"] <= 8 or type(row["state"]) is not int or not 0 <= row["state"] <= 9):
                raise ValueError("MT5 order identity is invalid or duplicated")
            seen.add(ticket)
            numbers = {field: decimal_value(row[field])
                       for field in ("volume_initial", "volume_current", "price_open", "sl", "tp")}
            setup = utc_milliseconds(row.get("time_setup_msc"))
            done = None if pending else utc_milliseconds(row.get("time_done_msc"))
            result.append({"symbol": self.symbol, "ticket": ticket, "type": row["type"], "state": row["state"],
                           "position_id": opaque_id(row["position_id"]) if row.get("position_id") else None,
                           "time_setup_msc": setup, "time_done_msc": done,
                           # Display ordering key: when the order last changed.
                           "time_msc": done or setup,
                           **{key: format(value, "f") for key, value in numbers.items()}})
        return result

    def _deals(self, rows, contract, currency, history=True):
        contract_size = self._contract_size(contract, currency)
        result, seen = [], set()
        for row in rows:
            if row.get("type") not in (0, 1):
                continue
            ticket = opaque_id(row["ticket"])
            if ticket in seen and history:
                continue
            if ticket in seen or row["symbol"] != self.symbol or type(row.get("entry")) is not int \
                    or not 0 <= row["entry"] <= 3:
                raise ValueError("MT5 deal identity is invalid or duplicated")
            seen.add(ticket)
            numbers = {field: decimal_value(row[field])
                       for field in ("volume", "price", "commission", "swap", "profit", "fee")}
            if numbers["volume"] <= 0 or numbers["price"] <= 0:
                raise ValueError("Invalid MT5 deal volume or price")
            position = row.get("position_id")
            result.append({"symbol": self.symbol, "ticket": ticket, "order": opaque_id(row["order"]),
                           # A position id of 0 means the deal belongs to no position.
                           "position_id": None if position in (None, 0) else opaque_id(position),
                           "type": row["type"], "entry": row["entry"], "contract_size": contract_size,
                           "time_msc": utc_milliseconds(row.get("time_msc")),
                           **{key: format(value, "f") for key, value in numbers.items()}})
        return result

    @staticmethod
    def _contract_size(contract, currency):
        if (type(contract.get("trade_calc_mode")) is int
                and contract["trade_calc_mode"] in CFD_MODES and contract.get("currency_profit") == currency
                and contract.get("trade_contract_size") is not None):
            value = decimal_value(contract["trade_contract_size"])
            return format(value, "f") if value > 0 else None
        return None

    def _positions(self, positions, contract, currency):
        contract_size = self._contract_size(contract, currency)
        observed = {}
        tickets = set()
        for row in positions:
            identifier, ticket = opaque_id(row["identifier"]), opaque_id(row["ticket"])
            if (identifier in observed or ticket in tickets or row["symbol"] != self.symbol
                    or type(row["type"]) is not int or row["type"] not in (0, 1)):
                raise ValueError("MT5 position identity is invalid or duplicated")
            numbers = {field: decimal_value(row[field])
                       for field in ("volume", "price_open", "price_current", "profit", "sl", "tp")}
            if any(numbers[field] <= 0 for field in ("volume", "price_open", "price_current")):
                raise ValueError("Invalid active MT5 position volume or price")
            original, updated = (utc_milliseconds(row.get(field))
                                 for field in ("time_msc", "time_update_msc"))
            if original is not None and updated is not None and updated < original:
                raise ValueError("MT5 position timestamps disagree")
            observed[identifier] = {
                "symbol": self.symbol, "identifier": identifier, "ticket": ticket, "type": row["type"],
                "time_msc": original, "time_update_msc": updated, "contract_size": contract_size,
                **{key: format(value, "f") for key, value in numbers.items()},
            }
            tickets.add(ticket)
        return list(observed.values())
