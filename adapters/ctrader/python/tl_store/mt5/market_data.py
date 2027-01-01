"""MT5 native contracts and quotes via the public NautilusTrader client API."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import re
import time

from websockets.exceptions import WebSocketException

from nautilus_trader.live import BarsResponse
from nautilus_trader.live.clients import DataClientFactory, MarketDataClient
from nautilus_trader.model import BookType, Cfd, Currency, InstrumentId, Price, Quantity, QuoteTick, Symbol, Venue

from ..observation_metadata import ObservationMetadata
from .bar_history import native_bars
from .broker_clock import MT5BrokerClock, trading_day
from .depth import snapshot
from .gateway import GatewayProfile, MT5Gateway, MT5GatewayError, SYMBOL, private_endpoint
from .quote_recovery import QuoteRecovery, quote_cursor
from .status_feed import InstrumentStatusFeed


@dataclass(frozen=True)
class MT5DataConfig:
    profile: GatewayProfile
    token: str = field(repr=False)


def number(value):
    try:
        result = Decimal(str(value))
    except InvalidOperation:
        raise ValueError("Invalid MT5 number") from None
    if not result.is_finite():
        raise ValueError("Non-finite MT5 number")
    return result


@dataclass(frozen=True)
class MT5Contract:
    instrument: Cfd
    contract_size: Decimal
    minimum: Decimal
    maximum: Decimal
    step: Decimal

    @classmethod
    def from_symbol(cls, raw, asset_class, timestamp_ns):
        symbol, digits = raw["name"], raw["digits"]
        if not isinstance(symbol, str) or not SYMBOL.fullmatch(symbol) or type(digits) is not int or not 0 <= digits <= 16:
            raise ValueError("Invalid MT5 symbol or price precision")
        tick_size = number(raw["trade_tick_size"])
        contract = number(raw["trade_contract_size"])
        minimum, maximum, steps = (
            number(raw[key]) for key in ("volume_min", "volume_max", "volume_step")
        )
        if (tick_size <= 0 or tick_size != tick_size.quantize(Decimal(1).scaleb(-digits))
                or contract <= 0 or minimum <= 0 or maximum < minimum or steps <= 0):
            raise ValueError("Invalid native MT5 broker contract")
        base_min, base_max, base_step = minimum * contract, maximum * contract, steps * contract
        precision = max(0, *(-value.normalize().as_tuple().exponent for value in (base_min, base_max, base_step, contract)))
        if precision > 16:
            raise ValueError("Unsupported MT5 quantity precision")
        def quantity(value):
            return Quantity.from_str(format(value, f".{precision}f"))
        inst = Cfd(
            instrument_id=InstrumentId(Symbol(symbol), Venue("MT5")), raw_symbol=Symbol(symbol),
            asset_class=asset_class, base_currency=Currency.from_str(raw["currency_base"]),
            quote_currency=Currency.from_str(raw["currency_profit"]), price_precision=digits,
            size_precision=precision, price_increment=Price.from_str(format(tick_size, f".{digits}f")),
            size_increment=quantity(base_step), min_quantity=quantity(base_min),
            max_quantity=quantity(base_max), lot_size=quantity(contract),
            ts_event=timestamp_ns, ts_init=timestamp_ns,
        )
        return cls(inst, contract, minimum, maximum, steps)

    def quantity_to_lots(self, quantity):
        units = number(quantity)
        lots = units / self.contract_size
        if (lots * self.contract_size != units or not self.minimum <= lots <= self.maximum
                or lots % self.step != 0):
            raise ValueError("Quantity is outside the native MT5 broker lot contract")
        return lots

    def quote(self, event, *, utc_timestamp_ns, collector=False):
        bid, ask = number(event["bid"]), number(event["ask"])
        digits = self.instrument.price_precision
        stamp, received = event["time_msc"], event.get("gateway_received_ns", 0)
        live = event.get("decision_ready", False)
        unit = Decimal(1).scaleb(-digits)
        if (event.get("event") != "quote" or event.get("symbol") != self.instrument.id.symbol.value
                or bid <= 0 or ask < bid or bid.quantize(unit) != bid or ask.quantize(unit) != ask
                or type(stamp) is not int or not 0 < stamp < 2**64 // 1_000_000
                or type(utc_timestamp_ns) is not int or not 0 <= utc_timestamp_ns < 2**64
                or (not collector and utc_timestamp_ns == 0)
                or type(live) is not bool
                or ((live or collector) and (type(received) is not int or not 0 < received < 2**64))):
            raise ValueError("Invalid MT5 quote observation")
        zero = Quantity.from_str(format(Decimal(0), f".{self.instrument.size_precision}f"))
        return QuoteTick(self.instrument.id, Price.from_str(format(bid, f".{digits}f")),
                         Price.from_str(format(ask, f".{digits}f")), zero, zero,
                         utc_timestamp_ns, received if live or collector else 0)


class MT5QuoteProjector:
    """Keep raw recovery quotes outside the live bar clock."""
    def __init__(self):
        self.clock = MT5BrokerClock()

    def project(self, contract, event):
        if not self.clock.observe(event) or not self.clock.ready:
            return None
        source_ns = event["time_msc"] * 1_000_000
        return contract.quote(event, utc_timestamp_ns=self.clock.utc_ns(source_ns))


class MT5DataClient(MarketDataClient):
    def __init__(self, *, options, asset_class, qualification_only=False, expected_currency=None,
                 on_stream_loss=None, collector_mode=False, **kwargs):
        super().__init__(**kwargs)
        self._mt5_options = options
        self._qualification_only = qualification_only
        self._expected_currency = expected_currency
        self._on_stream_loss = on_stream_loss
        self._mt5_asset_class = asset_class
        self._collector_mode = collector_mode
        self._mt5_source = None
        self._mt5_projector = None
        self._reader = None
        self._mt5_contracts = {}
        self._mt5_symbols = set()
        self._quote_recovery = None
        self._quote_subscription_lock = asyncio.Lock()
        self._depth_subscription_lock = asyncio.Lock()
        self._depth_reader = None
        self._depth_source = None
        self._calendar_task = None
        self.instrument_status = InstrumentStatusFeed(self, self._session_report)

    def _gateway(self):
        return MT5Gateway(self._mt5_options.profile, self._mt5_options.token, readonly=True)

    def _check_currency(self, source):
        if self._expected_currency is not None and source.account.get("currency") != self._expected_currency:
            raise MT5GatewayError("ACCOUNT_MISMATCH", "MT5 account currency differs from the configured source")

    def _contract(self, instrument_id):
        contract = self._mt5_contracts.get(instrument_id.symbol.value)
        if contract is None or instrument_id != contract.instrument.id:
            raise ValueError("The instrument is outside this MT5 data client")
        return contract

    async def _session_report(self, name):
        return await self._mt5_source.request("symbol_sessions", {"symbol": name})

    async def _connect(self):
        if self._qualification_only:
            raise MT5GatewayError("QUALIFICATION_ONLY", "MT5 Store is limited to offline assembly")
        source = self._gateway()
        if self._on_stream_loss is not None:
            source.watch_stream_loss(self._on_stream_loss)
        async with asyncio.timeout(30):
            await source.__aenter__()
        self._mt5_source = source
        self._mt5_projector = MT5QuoteProjector()
        try:
            self._check_currency(source)
            self._mt5_contracts = {
                name: MT5Contract.from_symbol(source.instruments[name], self._mt5_asset_class, self.clock.timestamp_ns())
                for name in self._mt5_options.profile.symbols
            }
            for contract in self._mt5_contracts.values():
                self._handle_instrument(contract.instrument)
            self._reader = self.create_task(self._read_mt5(), "mt5-readonly-quotes")
        except BaseException:
            await self._disconnect()
            raise

    async def _disconnect(self):
        await self.instrument_status.shutdown()
        tasks = [task for task in (self._reader, self._depth_reader, self._calendar_task) if task is not None]
        source = self._mt5_source
        self._reader = self._depth_reader = self._calendar_task = None
        self._mt5_source = self._mt5_projector = self._quote_recovery = None
        self._mt5_symbols.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        depth, self._depth_source = self._depth_source, None
        try:
            if depth is not None:
                await depth.close()
        finally:
            if source is not None:
                await source.close()

    async def _subscribe_quotes(self, command):
        contract = self._contract(command.instrument_id)
        name = command.instrument_id.symbol.value
        async with self._quote_subscription_lock:
            if name in self._mt5_symbols:
                return
            self._mt5_symbols.add(name)
            try:
                if self._collector_mode:
                    params = getattr(command, "params", None) or {}
                    raw = params.get("resume_after")
                    recovery = QuoteRecovery(contract, self._handle_data, quote_cursor(raw) if raw is not None else None)
                    self._quote_recovery = recovery
                    await recovery.subscribe(self._mt5_source)
                else:
                    await self._mt5_source.subscribe(name)
            except BaseException:
                self._mt5_symbols.discard(name)
                self._quote_recovery = None
                raise

    async def _unsubscribe_quotes(self, command):
        name = command.instrument_id.symbol.value
        async with self._quote_subscription_lock:
            if name in self._mt5_symbols and command.instrument_id == self._mt5_contracts[name].instrument.id:
                if not (self._collector_mode and self._reader is not None and self._reader.done()):
                    await self._mt5_source.request("unsubscribe", {"symbols": [name]})
                self._mt5_symbols.remove(name)
                self._quote_recovery = None

    async def _subscribe_instrument_status(self, command):
        self._contract(command.instrument_id)
        if self._collector_mode:
            server = getattr(self._mt5_source, "server", None) or self._mt5_options.profile.server
            if server == "ICMarketsSC-Demo" and self._calendar_task is None:
                close = self._publish_calendar(command.instrument_id)
                self._calendar_task = self.create_task(
                    self._calendar_loop(command.instrument_id, close), "mt5-broker-calendar")
        else:
            await self.instrument_status.subscribe(command.instrument_id.symbol.value)

    async def _unsubscribe_instrument_status(self, command):
        name = command.instrument_id.symbol.value
        if name not in self._mt5_contracts or command.instrument_id != self._mt5_contracts[name].instrument.id:
            return
        if self._collector_mode:
            task, self._calendar_task = self._calendar_task, None
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        else:
            await self.instrument_status.unsubscribe(name)

    def _publish_calendar(self, instrument_id):
        now = time.time_ns()
        fields = trading_day(now // 10**9)
        self._handle_data(ObservationMetadata("session", (str(instrument_id),), 0, now,
                                              fields, {}).as_nautilus_data())
        return fields["daily_close_utc_ns"]

    async def _calendar_loop(self, instrument_id, close):
        while True:
            now = time.time_ns()
            if now >= close:
                close = self._publish_calendar(instrument_id)
            await asyncio.sleep(min(60, max(0, (close - now) / 10**9)))

    async def _read_mt5(self):
        source = self._mt5_source
        try:
            while True:
                event = await source.next_event()
                if event["event"] == "gap":
                    raise MT5GatewayError("QUOTE_GAP", "Reconnect and resubscribe to the MT5 quote stream")
                if event["event"] == "quote" and event["symbol"] in self._mt5_symbols:
                    if self._collector_mode:
                        self._quote_recovery.receive(event)
                    else:
                        quote = self._mt5_projector.project(self._mt5_contracts[event["symbol"]], event)
                        if quote is not None:
                            self._handle_data(quote)
        except asyncio.CancelledError:
            raise
        except BaseException:
            await source.close()
            raise

    async def _subscribe_book_depth(self, command):
        if not self._collector_mode:
            return await super()._subscribe_book_depth(command)
        self._contract(command.instrument_id)
        depth = getattr(command, "depth", None)
        if depth is None or (type(depth) is int and depth == 0):
            depth = 10
        if command.book_type != BookType.L2_MBP or type(depth) is not int or not 1 <= depth <= 256:
            raise ValueError("MT5 depth requires 1 to 256 levels of L2_MBP")
        async with self._depth_subscription_lock:
            if self._depth_reader is None:
                self._depth_reader = self.create_task(self._read_depth(command.instrument_id, depth), "mt5-readonly-depth")

    async def _unsubscribe_book_depth(self, command):
        if not self._collector_mode:
            return await super()._unsubscribe_book_depth(command)
        self._contract(command.instrument_id)
        async with self._depth_subscription_lock:
            task, self._depth_reader = self._depth_reader, None
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    def _depth_status(self, instrument_id, reason):
        self._handle_data(ObservationMetadata(
            "depth", (str(instrument_id),), 0, time.time_ns(),
            dict(status="unavailable", reason=reason), {},
        ).as_nautilus_data())

    async def _read_depth(self, instrument_id, depth):
        symbol = instrument_id.symbol.value
        previous = None
        while True:
            source = self._depth_source = self._gateway()
            retry = 5
            try:
                try:
                    async with asyncio.timeout(30):
                        await source.__aenter__()
                        self._check_currency(source)
                        await source.subscribe_depth(symbol)
                except OSError as error:
                    raise MT5GatewayError("UNAVAILABLE", "MT5 depth connection failed") from error
                while True:
                    event = await source.next_event()
                    if event.get("event") == "depth_gap" and event.get("symbol") == symbol:
                        self._depth_status(instrument_id, "disconnected")
                        continue
                    metadata, book = snapshot(event, instrument_id, depth)
                    session, sequence = event["session"], event["sequence"]
                    if previous is not None:
                        old_session, old_sequence = previous["session"], previous["sequence"]
                        if session == old_session and sequence <= old_sequence:
                            if event == previous:
                                continue
                            raise MT5GatewayError("PROTOCOL_ERROR", "MT5 depth sequence regressed or conflicted")
                        if session != old_session or sequence != old_sequence + 1:
                            gap = dict(stream="depth", previous_session=old_session, next_session=session)
                            if session == old_session:
                                gap.update(missing_from=old_sequence + 1, missing_to=sequence - 1)
                            self._handle_data(ObservationMetadata(
                                "gap", (str(instrument_id),), 0, book.ts_init, gap, {},
                            ).as_nautilus_data())
                    self._handle_data(metadata)
                    self._handle_data(book)
                    previous = event
            except MT5GatewayError as error:
                reason = {"DEPTH_UNAVAILABLE": "unsupported", "DEPTH_NOT_READY": "waiting"}.get(
                    error.code, "disconnected")
                if reason == "unsupported":
                    retry = 60
                self._depth_status(instrument_id, reason)
            except (TimeoutError, WebSocketException):
                self._depth_status(instrument_id, "disconnected")
            finally:
                self._depth_source = None
                await source.close()
            await asyncio.sleep(retry)

    async def _request_bars(self, request):
        if not self._collector_mode:
            from .bar_history import _PERIODS
            bar_type = request.bar_type
            native = _PERIODS.get((bar_type.spec.aggregation, bar_type.spec.step))
            if (bar_type.is_internally_aggregated() or native is None
                    or str(bar_type.spec.price_type) != "BID"):
                raise ValueError(
                    "MT5 native history covers only M1/M5/M15/M30/H1/H4/D1 BID bars; "
                    "INTERNAL quote bars and other periods have no warmup history"
                )
            return await super()._request_bars(request)
        self._contract(request.bar_type.instrument_id)
        server = getattr(self._mt5_source, "server", None) or self._mt5_options.profile.server
        bars, metadata, start, end, received_ns = await native_bars(
            request, self._bars_gateway, server=server)
        self._handle_response(BarsResponse(
            self.client_id, request.bar_type, bars, request.request_id, received_ns,
            start=start, end=end, params={"observation_metadata": metadata},
        ))

    @asynccontextmanager
    async def _bars_gateway(self):
        async with self._gateway() as source:
            self._check_currency(source)
            yield source


class MT5DataClientFactory(DataClientFactory):
    def __init__(self, options, asset_class, *, qualification_only=False, expected_currency=None,
                 on_stream_loss=None, collector_mode=False):
        if not isinstance(options, MT5DataConfig):
            raise TypeError("MT5DataConfig required")
        if collector_mode and (
            not options.profile.demo or len(options.profile.symbols) != 1
            or not isinstance(expected_currency, str) or re.fullmatch(r"[A-Z]{3}", expected_currency) is None
        ):
            raise ValueError("Collector data requires an exact single-symbol MT5 Demo profile and currency")
        if collector_mode:
            private_endpoint(options.profile)
        self.options = options
        self.asset_class = asset_class
        self.qualification_only = qualification_only
        self.expected_currency = expected_currency
        self.on_stream_loss = on_stream_loss
        self.collector_mode = collector_mode
        self.data_client = None  # the client last created; read ``.instrument_status`` for status fields/session window

    def create(self, *, name, config, cache, clock):
        self.data_client = MT5DataClient(name=name, config=config, cache=cache, clock=clock, venue=Venue("MT5"),
                             options=self.options, asset_class=self.asset_class,
                             qualification_only=self.qualification_only, expected_currency=self.expected_currency,
                             on_stream_loss=self.on_stream_loss, collector_mode=self.collector_mode)
        return self.data_client
