"""Authenticated client for the MT5 terminal protocol."""

import asyncio
from dataclasses import dataclass, field
import ipaddress
import itertools
import json
import logging
import re
from urllib.parse import urlsplit

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException


LOG = logging.getLogger(__name__)


READ_OPERATIONS = frozenset({
    "hello", "account", "symbols", "positions", "orders", "deals",
    "history_orders", "bars", "bars_page", "ping", "subscribe", "unsubscribe",
    "subscribe_depth", "unsubscribe_depth", "order_calc_margin", "submission_outcome",
    "symbol_sessions",
})
SYMBOL = re.compile(r"[A-Za-z0-9_+.#-]{1,64}", re.ASCII)
LOCAL_SERVICES = frozenset({"localhost", "mt5", "mt5-gateway"})


class MT5GatewayError(RuntimeError):
    def __init__(self, code, message):
        self.code = code
        super().__init__(f"{code}: {message}")


class ServerBinding:
    """Shared hello result so the read-only and execution gateways adopt one server name."""

    def __init__(self):
        self.value = None

    def adopt(self, server):
        if not isinstance(server, str) or not server or server.strip() != server or any(ord(c) < 32 for c in server):
            raise MT5GatewayError("ACCOUNT_MISMATCH", "Unexpected MT5 account or protocol")
        if self.value is None:
            self.value = server
        elif self.value != server:
            raise MT5GatewayError("ACCOUNT_MISMATCH", "MT5 read-only and execution servers differ")
        return self.value


@dataclass(frozen=True)
class GatewayProfile:
    endpoint: str
    login: int
    server: str
    demo: bool
    symbols: tuple[str, ...]
    discover_server: bool = False
    server_binding: ServerBinding | None = field(default=None, compare=False, repr=False, hash=False)

    def __post_init__(self):
        address = urlsplit(self.endpoint)
        if (address.scheme not in {"ws", "wss"} or not address.hostname
                or address.username is not None or address.password is not None
                or address.query or address.fragment):
            raise ValueError("Use a private gateway address with no embedded credentials")
        if address.scheme == "ws" and address.hostname not in LOCAL_SERVICES:
            try:
                host = ipaddress.ip_address(address.hostname)
                private = host.is_loopback or (
                    host.version == 4 and any(host in net for net in (
                        ipaddress.ip_network("10.0.0.0/8"),
                        ipaddress.ip_network("172.16.0.0/12"),
                        ipaddress.ip_network("192.168.0.0/16"),
                    ))
                )
            except ValueError:
                private = False
            if not private:
                raise ValueError("Unencrypted WebSocket requires an explicit private address")
        if type(self.login) is not int or not 0 < self.login < 2**63:
            raise ValueError("An exact positive MT5 login is required")
        if type(self.discover_server) is not bool:
            raise ValueError("An exact MT5 server and explicit account mode are required")
        if self.discover_server:
            if (not isinstance(self.server, str) or self.server.strip() != self.server
                    or any(ord(c) < 32 for c in self.server) or type(self.demo) is not bool):
                raise ValueError("An exact MT5 server and explicit account mode are required")
            if self.server_binding is not None and not isinstance(self.server_binding, ServerBinding):
                raise TypeError("MT5 server binding required")
        elif (not isinstance(self.server, str) or not self.server
                or self.server.strip() != self.server or any(ord(c) < 32 for c in self.server)
                or type(self.demo) is not bool):
            raise ValueError("An exact MT5 server and explicit account mode are required")
        if (not isinstance(self.symbols, tuple) or not 1 <= len(self.symbols) <= 128
                or len(set(self.symbols)) != len(self.symbols)
                or any(not isinstance(name, str) or not SYMBOL.fullmatch(name) for name in self.symbols)):
            raise ValueError("Exact MT5 symbol names are required")


PRIVATE_V4 = tuple(map(ipaddress.ip_network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")))


def private_endpoint(profile):
    if not isinstance(profile, GatewayProfile):
        raise TypeError("MT5 gateway profile required")
    endpoint = urlsplit(profile.endpoint)
    host = endpoint.hostname
    if host not in LOCAL_SERVICES:
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            raise ValueError("MT5 Store requires an explicit private gateway endpoint") from None
        if not address.is_loopback and not (address.version == 4 and any(address in net for net in PRIVATE_V4)):
            raise ValueError("MT5 Store requires an explicit private gateway endpoint")
    if endpoint.path not in {"", "/"}:
        raise ValueError("MT5 Store requires a dedicated private gateway listener")
    if host in {"localhost", "::1"} or (host not in LOCAL_SERVICES and ipaddress.ip_address(host).is_loopback):
        host = "loopback"
    return host, endpoint.port or (443 if endpoint.scheme == "wss" else 80)


class MT5Gateway:
    def __init__(self, profile, token, *, readonly=True, timeout=10.0):
        if not isinstance(profile, GatewayProfile):
            raise TypeError("GatewayProfile required")
        if not isinstance(token, str) or not re.fullmatch(r"[!-~]{24,512}", token):
            raise ValueError("An MT5 gateway bearer token is required")
        if type(readonly) is not bool or not 0 < timeout <= 30:
            raise ValueError("Explicit gateway role and bounded timeout required")
        self.profile = profile
        self.readonly = readonly
        self.timeout = timeout
        self._token = token
        self._cid = itertools.count(1)
        self._pending = {}
        self._events = asyncio.Queue(maxsize=1024)
        self._socket = None
        self._reader = None
        self._retired = False
        self._on_stream_loss = None
        self._stream_subscribed = False
        self.account = {}
        self.instruments = {}
        self.server = profile.server

    async def __aenter__(self):
        if self._socket is not None or self._retired:
            raise MT5GatewayError("DISCONNECTED", "Create a fresh session and reconcile")
        self._socket = await connect(
            self.profile.endpoint, additional_headers={"Authorization": "Bearer " + self._token},
            compression=None, proxy=None, open_timeout=self.timeout, close_timeout=1,
            max_size=1024 * 1024, max_queue=16,
        )
        self._reader = asyncio.create_task(self._read())
        try:
            greeting = await self.request("hello")
            reported_server = greeting.get("account_server") if isinstance(greeting, dict) else None
            if (not isinstance(greeting, dict) or greeting.get("connected") is not True
                    or greeting.get("protocol_version") != 1 or not greeting.get("session")
                    or greeting.get("account_login") != self.profile.login
                    or not isinstance(reported_server, str) or not reported_server):
                raise MT5GatewayError("ACCOUNT_MISMATCH", "Unexpected MT5 account or protocol")
            if self.profile.discover_server:
                if self.profile.server_binding is not None:
                    self.server = self.profile.server_binding.adopt(reported_server)
                else:
                    self.server = reported_server
            elif reported_server != self.profile.server:
                raise MT5GatewayError("ACCOUNT_MISMATCH", "Unexpected MT5 account or protocol")
            else:
                self.server = self.profile.server
            if (greeting.get("read_only") is not self.readonly
                    or (not self.readonly and greeting.get("trade_allowed") is not True)):
                raise MT5GatewayError("ROLE_MISMATCH", "Gateway role does not match the requested session")
            self.account = await self.request("account")
            mode = 0 if self.profile.demo else 2
            if (not isinstance(self.account, dict)
                    or (self.account.get("login"), self.account.get("server")) != (self.profile.login, self.server)
                    or type(self.account.get("trade_mode")) is not int or self.account["trade_mode"] != mode):
                raise MT5GatewayError("ACCOUNT_MISMATCH", "Unexpected MT5 account mode or identity")
            rows = await self.request("symbols", {"symbols": list(self.profile.symbols)})
            if (not isinstance(rows, list) or len(rows) != len(self.profile.symbols)
                    or any(not isinstance(row, dict) or not isinstance(row.get("name"), str) for row in rows)
                    or {row["name"] for row in rows} != set(self.profile.symbols)):
                raise MT5GatewayError("SYMBOL_MISMATCH", "Terminal did not resolve the exact requested symbols")
            self.instruments = {row["name"]: row for row in rows}
            return self
        except BaseException:
            await self.close()
            raise

    async def __aexit__(self, *_):
        await self.close()

    def _retire(self, *, notify_loss):
        if self._retired:
            return
        self._retired = True
        for pending in self._pending.values():
            if not pending.done():
                pending.set_result(None)
        while not self._events.empty():
            self._events.get_nowait()
        self._events.put_nowait(None)
        if notify_loss and self._stream_subscribed and self._on_stream_loss is not None:
            try:
                self._on_stream_loss()
            except Exception:
                LOG.exception("MT5 stream loss callback failed")

    async def close(self, *, notify_loss=False):
        """Close the session and report continuity loss when invalidated by a failure."""
        self._retire(notify_loss=notify_loss)
        if self._socket is not None:
            try:
                await self._socket.close()
            finally:
                if self._reader is not None:
                    self._reader.cancel()
                    await asyncio.gather(self._reader, return_exceptions=True)
                self._reader = self._socket = None

    def watch_stream_loss(self, callback):
        """Notify the host once when a monitored subscription loses continuity."""
        self._on_stream_loss = callback

    async def _read(self):
        try:
            async for raw in self._socket:
                message = json.loads(raw)
                if not isinstance(message, dict):
                    break
                if type(message.get("id")) is int and type(message.get("ok")) is bool:
                    future = self._pending.get(message["id"])
                    if future is not None and not future.done():
                        future.set_result(message)
                elif message.get("event") in {"quote", "gap", "transaction", "depth", "depth_gap"}:
                    if (message["event"] == "gap"
                            and (not self.readonly or self._on_stream_loss is not None)):
                        break  # An opted-in strategy must rebuild after a continuity loss.
                    if (message.get("event") != "transaction"
                            and message.get("symbol") not in self.profile.symbols):
                        break
                    self._events.put_nowait(message)
                else:
                    break
        except (WebSocketException, OSError, ValueError, asyncio.QueueFull):
            pass
        finally:
            self._retire(notify_loss=True)

    async def request(self, operation, parameters=None):
        if operation not in READ_OPERATIONS | {"send"}:
            raise ValueError("Unsupported MT5 gateway operation")
        if operation == "order_calc_margin" and not self.readonly:
            raise ValueError("The margin calculation requires a Collector session")
        if self.readonly and (operation in {"send", "submission_outcome"} or (parameters or {}).get("execution")):
            raise ValueError("The gateway session is read-only")
        if self._socket is None or self._retired:
            raise MT5GatewayError("DISCONNECTED", "Create a fresh session and reconcile")
        message_id = next(self._cid)
        response = asyncio.get_running_loop().create_future()
        self._pending[message_id] = response
        try:
            async with asyncio.timeout(self.timeout):
                await self._socket.send(json.dumps({"id": message_id, "op": operation,
                                                   "params": parameters or {}}, allow_nan=False))
                message = await response
        except asyncio.CancelledError:
            if operation == "send":
                await self.close(notify_loss=True)
            raise
        except (WebSocketException, OSError, TimeoutError) as error:
            if operation == "send":
                await self.close(notify_loss=True)
                raise MT5GatewayError("OUTCOME_UNKNOWN", "Reconcile before submitting another order") from error
            raise MT5GatewayError("UNAVAILABLE", "The gateway did not answer the query") from error
        finally:
            self._pending.pop(message_id, None)
        if message is None:
            code = "OUTCOME_UNKNOWN" if operation == "send" else "DISCONNECTED"
            raise MT5GatewayError(code, "Create a fresh session and reconcile")
        if not message["ok"]:
            error = message.get("error")
            raw_code = error.get("code") if isinstance(error, dict) else None
            code = raw_code if isinstance(raw_code, str) and re.fullmatch(r"[A-Z_]{1,40}", raw_code) else "PROTOCOL_ERROR"
            if code in {"ACCOUNT_CHANGED", "OUTCOME_UNKNOWN", "PROTOCOL_ERROR"}:
                await self.close(notify_loss=True)
            raise MT5GatewayError(code, "The MT5 gateway refused or did not complete the operation")
        return message.get("data")

    async def subscribe(self, symbol, *, execution=False):
        if symbol not in self.instruments:
            raise ValueError("The symbol is outside this gateway profile")
        self._stream_subscribed = True
        ack = await self.request("subscribe", {"symbols": [symbol], "execution": execution})
        if (not isinstance(ack, dict) or symbol not in ack.get("symbols", [])
                or symbol not in ack.get("active_ea_symbols", []) or ack.get("execution") is not execution):
            await self.close(notify_loss=True)
            raise MT5GatewayError("EA_UNAVAILABLE", "The exact MT5 symbol has no active EA")

    async def subscribe_depth(self, symbol):
        """Subscribe to full native depth snapshots on the read-only Collector."""
        if not self.readonly or symbol not in self.instruments:
            raise ValueError("Depth requires the exact symbol on the read-only gateway")
        self._stream_subscribed = True
        ack = await self.request("subscribe_depth", {"symbols": [symbol]})
        if not isinstance(ack, dict) or ack.get("symbols") != [symbol] or ack.get("depth") is not True:
            await self.close(notify_loss=True)
            raise MT5GatewayError("PROTOCOL_ERROR", "The exact MT5 depth subscription was not acknowledged")

    async def unsubscribe_depth(self, symbol):
        if not self.readonly or symbol not in self.instruments:
            raise ValueError("Depth requires the exact symbol on the read-only gateway")
        ack = await self.request("unsubscribe_depth", {"symbols": [symbol]})
        if not isinstance(ack, dict) or ack.get("symbols") != [] or ack.get("depth") is not False:
            await self.close(notify_loss=True)
            raise MT5GatewayError("PROTOCOL_ERROR", "The MT5 depth unsubscription was not acknowledged")

    async def next_event(self):
        if self._retired:
            raise MT5GatewayError("DISCONNECTED", "Create a fresh session and reconcile")
        event = await self._events.get()
        if event is None:
            raise MT5GatewayError("DISCONNECTED", "Create a fresh session and reconcile")
        return event
