"""MT5 native contracts and quotes via the public NautilusTrader client API."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from nautilus_trader.live.clients import DataClientFactory, MarketDataClient
from nautilus_trader.model import Cfd, Currency, InstrumentId, Price, Quantity, QuoteTick, Symbol, Venue

from .broker_clock import MT5BrokerClock
from .gateway import MT5GatewayError, SYMBOL
from .readonly import MT5ReadOnlyCollector, MT5ReadOnlyConfig
from .status_feed import InstrumentStatusFeed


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

    def quote(self, event, *, utc_timestamp_ns):
        bid, ask = number(event["bid"]), number(event["ask"])
        digits = self.instrument.price_precision
        stamp, received = event["time_msc"], event.get("gateway_received_ns", 0)
        live = event.get("decision_ready", False)
        unit = Decimal(1).scaleb(-digits)
        if (event.get("event") != "quote" or event.get("symbol") != self.instrument.id.symbol.value
                or bid <= 0 or ask < bid or bid.quantize(unit) != bid or ask.quantize(unit) != ask
                or type(stamp) is not int or not 0 < stamp < 2**64 // 1_000_000
                or type(utc_timestamp_ns) is not int or not 0 < utc_timestamp_ns < 2**64
                or type(live) is not bool or (live and (type(received) is not int or not 0 < received < 2**64))):
            raise ValueError("Invalid MT5 quote observation")
        zero = Quantity.from_str(format(Decimal(0), f".{self.instrument.size_precision}f"))
        return QuoteTick(self.instrument.id, Price.from_str(format(bid, f".{digits}f")),
                         Price.from_str(format(ask, f".{digits}f")), zero, zero,
                         utc_timestamp_ns, received if live else 0)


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
                 on_stream_loss=None, **kwargs):
        super().__init__(**kwargs)
        self._mt5_options = options
        self._qualification_only = qualification_only
        self._expected_currency = expected_currency
        self._on_stream_loss = on_stream_loss
        self._mt5_asset_class = asset_class
        self._mt5_source = None
        self._mt5_projector = None
        self._mt5_reader = None
        self._mt5_contracts = {}
        self._mt5_symbols = set()
        self.instrument_status = InstrumentStatusFeed(self, self._session_report)

    async def _session_report(self, name):
        return await self._mt5_source.gateway.request("symbol_sessions", {"symbol": name})

    async def _connect(self):
        if self._qualification_only:
            raise MT5GatewayError("QUALIFICATION_ONLY", "MT5 Store is limited to offline assembly")
        source = MT5ReadOnlyCollector(self._mt5_options)
        if self._on_stream_loss is not None:
            source.gateway.watch_stream_loss(self._on_stream_loss)
        async with asyncio.timeout(30):
            await source.__aenter__()
        self._mt5_source = source
        self._mt5_projector = MT5QuoteProjector()
        try:
            if self._expected_currency is not None and source.gateway.account.get("currency") != self._expected_currency:
                raise MT5GatewayError("ACCOUNT_MISMATCH", "MT5 account currency differs from the qualification profile")
            self._mt5_contracts = {
                name: MT5Contract.from_symbol(source.instrument(name), self._mt5_asset_class, self.clock.timestamp_ns())
                for name in self._mt5_options.profile.symbols
            }
            for contract in self._mt5_contracts.values():
                self._handle_instrument(contract.instrument)
            self._mt5_reader = self.create_task(self._read_mt5(), "mt5-readonly-quotes")
        except BaseException:
            await self._disconnect()
            raise

    async def _disconnect(self):
        await self.instrument_status.shutdown()
        reader, source = self._mt5_reader, self._mt5_source
        self._mt5_reader = self._mt5_source = self._mt5_projector = None
        self._mt5_symbols.clear()
        if reader is not None:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
        if source is not None:
            await source.__aexit__(None, None, None)

    async def _subscribe_quotes(self, command):
        name = command.instrument_id.symbol.value
        if name not in self._mt5_contracts or command.instrument_id != self._mt5_contracts[name].instrument.id:
            raise ValueError("The instrument is outside this MT5 data client")
        if name not in self._mt5_symbols:
            self._mt5_symbols.add(name)
            try:
                await self._mt5_source.subscribe_quotes(name)
            except BaseException:
                self._mt5_symbols.discard(name)
                raise

    async def _unsubscribe_quotes(self, command):
        name = command.instrument_id.symbol.value
        if name in self._mt5_symbols and command.instrument_id == self._mt5_contracts[name].instrument.id:
            await self._mt5_source.gateway.request("unsubscribe", {"symbols": [name]})
            self._mt5_symbols.remove(name)

    async def _subscribe_instrument_status(self, command):
        name = command.instrument_id.symbol.value
        if name not in self._mt5_contracts or command.instrument_id != self._mt5_contracts[name].instrument.id:
            raise ValueError("The instrument is outside this MT5 data client")
        await self.instrument_status.subscribe(name)

    async def _unsubscribe_instrument_status(self, command):
        name = command.instrument_id.symbol.value
        if name in self._mt5_contracts and command.instrument_id == self._mt5_contracts[name].instrument.id:
            await self.instrument_status.unsubscribe(name)

    async def _read_mt5(self):
        try:
            while True:
                event = await self._mt5_source.next_event()
                if event["event"] == "gap":
                    raise MT5GatewayError("QUOTE_GAP", "Reconnect and resubscribe to the MT5 quote stream")
                if event["event"] == "quote" and event["symbol"] in self._mt5_symbols:
                    quote = self._mt5_projector.project(self._mt5_contracts[event["symbol"]], event)
                    if quote is not None:
                        self._handle_data(quote)
        except asyncio.CancelledError:
            raise
        except BaseException:
            await self._mt5_source.__aexit__(None, None, None)
            raise


class MT5DataClientFactory(DataClientFactory):
    def __init__(self, options, asset_class, *, qualification_only=False, expected_currency=None,
                 on_stream_loss=None):
        if not isinstance(options, MT5ReadOnlyConfig):
            raise TypeError("MT5ReadOnlyConfig required")
        self.options = options
        self.asset_class = asset_class
        self.qualification_only = qualification_only
        self.expected_currency = expected_currency
        self.on_stream_loss = on_stream_loss
        self.data_client = None  # the client last created; read ``.instrument_status`` for status fields/session window

    def create(self, *, name, config, cache, clock):
        self.data_client = MT5DataClient(name=name, config=config, cache=cache, clock=clock, venue=Venue("MT5"),
                             options=self.options, asset_class=self.asset_class,
                             qualification_only=self.qualification_only, expected_currency=self.expected_currency,
                             on_stream_loss=self.on_stream_loss)
        return self.data_client
