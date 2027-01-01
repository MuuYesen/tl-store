"""Read-only MT5 leases for hosts consuming native broker observations."""

import asyncio
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import re
import stat

from .gateway import GatewayProfile, MT5Gateway, MT5GatewayError, private_endpoint
from .market_data import MT5DataConfig


class MT5ReadOnlyMarketLease:
    """Own one native read session for the configured account and symbols."""

    def __init__(self, config: MT5DataConfig, *, expected_currency: str):
        if not isinstance(config, MT5DataConfig):
            raise TypeError("MT5DataConfig required")
        if not isinstance(expected_currency, str) or not re.fullmatch(r"[A-Z]{3}", expected_currency):
            raise ValueError("An exact MT5 account currency is required")
        private_endpoint(config.profile)
        self.gateway = MT5Gateway(config.profile, config.token, readonly=True)
        self._expected_currency = expected_currency

    async def __aenter__(self):
        async with asyncio.timeout(30):
            await self.gateway.__aenter__()
        if self.gateway.account.get("currency") != self._expected_currency:
            await self.gateway.close()
            raise MT5GatewayError("ACCOUNT_MISMATCH", "MT5 account currency differs from the configured source")
        return self

    async def __aexit__(self, *error):
        await self.gateway.__aexit__(*error)

    async def account(self):
        row = await self.gateway.request("account")
        profile = self.gateway.profile
        mode = 0 if profile.demo else 2
        if (not isinstance(row, dict) or row.get("login") != profile.login
                or row.get("server") != self.gateway.server
                or type(row.get("trade_mode")) is not int or row["trade_mode"] != mode
                or row.get("currency") != self._expected_currency):
            await self.gateway.close()
            raise MT5GatewayError("ACCOUNT_MISMATCH", "MT5 account changed during read-only observation")
        return row

    def instrument(self, symbol):
        self._require_symbol(symbol)
        return dict(self.gateway.instruments[symbol])

    async def positions(self, symbol):
        self._require_symbol(symbol)
        rows = await self.gateway.request("positions", {"symbol": symbol})
        if not isinstance(rows, list) or any(not isinstance(row, dict) or row.get("symbol") != symbol for row in rows):
            raise MT5GatewayError("SYMBOL_MISMATCH", "Collector received an unrelated position")
        return rows

    async def history(self, operation, symbol, start, end, *, timeframe=None):
        self._require_symbol(symbol)
        if operation not in {"bars", "deals", "history_orders"}:
            raise ValueError("Use a read-only history operation")
        if (type(start) not in (int, float) or type(end) not in (int, float)
                or not math.isfinite(start) or not math.isfinite(end) or start < 0
                or not 0 <= end - start <= 31 * 86400):
            raise ValueError("An explicit MT5 history range of up to 31 days is required")
        params = {"symbol": symbol, "start": start, "end": end}
        if operation == "bars":
            if type(timeframe) is not int or timeframe <= 0:
                raise ValueError("Require the native MT5 history timeframe")
            params["timeframe"] = timeframe
        rows = await self.gateway.request(operation, params)
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise MT5GatewayError("PROTOCOL_ERROR", "MT5 history did not return rows")
        return rows if operation == "bars" else [row for row in rows if row.get("symbol") == symbol]

    async def subscribe_quotes(self, symbol):
        self._require_symbol(symbol)
        await self.gateway.subscribe(symbol)

    async def next_event(self):
        return await self.gateway.next_event()

    def _require_symbol(self, symbol):
        if symbol not in self.gateway.profile.symbols:
            raise ValueError("The symbol is outside this collector profile")


@dataclass(frozen=True)
class MT5DemoReadPlan:
    """A bounded private qualification session, with no execution material."""

    options: MT5DataConfig
    currency: str
    quote_count: int
    timeout_seconds: int

    def require_account(self, *, login, server, currency, symbol):
        profile = self.options.profile
        if (profile.login, profile.server, self.currency, profile.symbols) != (login, server, currency, (symbol,)):
            raise ValueError("MT5 Demo read plan differs from the approved application identity")


def bound_file(path, limit):
    """Read a bounded, owner-only file without following a final symlink."""
    path = Path(path)
    if not path.is_absolute() or ".." in path.parts or path.resolve() != path:
        raise ValueError("A canonical private MT5 qualification file is required")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as handle:
        info = os.fstat(handle.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1 or info.st_size > limit):
            raise ValueError("A bounded private MT5 qualification file is required")
        body = handle.read(limit + 1)
    if len(body) > limit:
        raise ValueError("MT5 qualification file exceeds its bound")
    return body


def read_qualification_json(path):
    """Read a protected, bounded file and reject ambiguous keys."""
    def unique(pairs):
        value = dict(pairs)
        if len(value) != len(pairs):
            raise ValueError("Duplicate MT5 qualification field")
        return value

    return json.loads(bound_file(path, 16384), object_pairs_hook=unique)


def load_demo_read_plan(path):
    value = read_qualification_json(path)
    keys = {"schema_version", "purpose", "endpoint", "account", "symbol", "token_file", "quote_count", "timeout_seconds"}
    if (not isinstance(value, dict) or set(value) != keys or type(value["schema_version"]) is not int
            or value["schema_version"] != 1 or value["purpose"] != "mt5-demo-read-only-qualification"):
        raise ValueError("Exact MT5 Demo read-only qualification plan required")
    account = value["account"]
    if (not isinstance(account, dict) or set(account) != {"login", "server", "demo", "currency"}
            or account["demo"] is not True or not isinstance(account["currency"], str)
            or re.fullmatch(r"[A-Z]{3}", account["currency"]) is None
            or type(value["quote_count"]) is not int or not 2 <= value["quote_count"] <= 10000
            or type(value["timeout_seconds"]) is not int or not 1 <= value["timeout_seconds"] <= 180):
        raise ValueError("Bounded MT5 Demo account and quote plan required")
    profile = GatewayProfile(value["endpoint"], account["login"], account["server"], True, (value["symbol"],))
    private_endpoint(profile)
    token = bound_file(value["token_file"], 514).decode("ascii").removesuffix("\n")
    MT5Gateway(profile, token, readonly=True)
    return MT5DemoReadPlan(MT5DataConfig(profile, token), account["currency"],
                           value["quote_count"], value["timeout_seconds"])
