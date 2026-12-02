"""Read-only collector interface for the exact account and configured instruments."""

from dataclasses import dataclass, field
import math

from .gateway import GatewayProfile, MT5Gateway, MT5GatewayError


@dataclass(frozen=True)
class MT5ReadOnlyConfig:
    profile: GatewayProfile
    token: str = field(repr=False)


class MT5ReadOnlyCollector:
    def __init__(self, config):
        if not isinstance(config, MT5ReadOnlyConfig):
            raise TypeError("MT5ReadOnlyConfig required")
        self.gateway = MT5Gateway(config.profile, config.token, readonly=True)

    async def __aenter__(self):
        await self.gateway.__aenter__()
        return self

    async def __aexit__(self, *error):
        await self.gateway.__aexit__(*error)

    async def account(self):
        row = await self.gateway.request("account")
        profile = self.gateway.profile
        if (not isinstance(row, dict) or row.get("login") != profile.login
                or row.get("server") != profile.server
                or row.get("trade_mode") != (0 if profile.demo else 2)):
            await self.gateway.close()
            raise MT5GatewayError("ACCOUNT_MISMATCH", "Collector account identity changed")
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
