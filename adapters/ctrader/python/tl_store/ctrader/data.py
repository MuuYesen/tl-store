"""Open API spot events mapped through the official queued data interface."""

import asyncio
from decimal import Decimal

from nautilus_trader.live import BarsResponse
from tl_store.observation_metadata import ObservationMetadata
from nautilus_trader.live.clients import MarketDataClient
from nautilus_trader.model import Price, Quantity, QuoteTick
from .bars import trendbar_period, trendbar_response
from .provider import integer, load_contracts
from .reports import price
from .errors import _cleanup_after_failure, _remember_cleanup


class CTraderDataClient(MarketDataClient):
    def __init__(self, *, options, session, **kwargs):
        super().__init__(**kwargs)
        self.options, self.session = options, session
        self.transport = None
        self.contracts = {}
        self._subscribed = set()
        self._sides = {}
        self._reader = None
        self._last_source_ts = 0
        self._observation_epoch = None
        self._observation_session = None
        self._last_received_mono = {}
        self.background_errors = []
        from .depth import DepthProjection
        self._depth = DepthProjection(self)
        self._depth_modes, self._depth_books = self._depth.modes, self._depth.books
        from .status_feed import InstrumentStatusFeed
        self.instrument_status = InstrumentStatusFeed(self)

    async def _connect(self):
        try:
            self.transport = await self.session.acquire(execution=False, market=True)
            self._account_id = self.transport.account_id
            if getattr(self.options, "read_only", False):
                state = await self.transport.state()
                self._observation_epoch = integer(state["epoch"])
                self._observation_session = state["session_id"]
            self.contracts = await load_contracts(
                self.transport, self.options, self.clock.timestamp_ns()
            )
            for spec in self.contracts.values():
                self._handle_instrument(spec.instrument)
            self._reader = self.create_task(self._events(), "ctrader-openapi-quotes")
        except BaseException as error:
            await _cleanup_after_failure(self,error,self._disconnect)
            raise

    async def _disconnect(self):
        self.background_errors = list(getattr(self,'background_errors',()))
        primary=None
        try:
            if self._reader:
                self._reader.cancel()
                outcomes = await asyncio.gather(self._reader, return_exceptions=True)
                self.background_errors.extend(e for e in outcomes
                    if isinstance(e,BaseException) and not isinstance(e,asyncio.CancelledError))
        except BaseException as error:
            primary=error
        try:
            if self.transport:
                feed=getattr(self,'instrument_status',None)
                if feed is not None:self.background_errors.extend(await feed.shutdown())
                depth=getattr(self,'_depth',None)
                if depth is not None:
                    try:self.background_errors.extend(await depth.shutdown())
                    except BaseException as error:
                        if primary is None:primary=error
                        else:_remember_cleanup(self,primary,error)
                try:await self.transport.close()
                except BaseException as error:
                    if primary is None:primary=error
                    else:_remember_cleanup(self,primary,error)
        finally:
            self._reader = self.transport = None
            self._sides.clear()
            self._subscribed.clear()
            self._last_source_ts = 0
            self._observation_session = self._observation_epoch = None
            self._last_received_mono = {}
        if primary is not None:raise primary

    def _spec(self, instrument_id):
        matches = [
            s for s in self.contracts.values() if s.instrument.id == instrument_id
        ]
        if len(matches) != 1:
            raise ValueError("Unknown cTrader instrument")
        return matches[0]

    async def _subscribe_quotes(self, command):
        spec = self._spec(command.instrument_id)
        if spec.symbol_id in self._subscribed:
            return
        self._subscribed.add(spec.symbol_id)
        try:
            await self.transport.request(
                "subscribe_spots",
                {"symbolId": [spec.symbol_id], "subscribeToSpotTimestamp": True},
            )
        except BaseException:
            self._subscribed.discard(spec.symbol_id)
            self._sides.pop(spec.symbol_id, None)
            raise

    async def _unsubscribe_quotes(self, command):
        spec = self._spec(command.instrument_id)
        if spec.symbol_id not in self._subscribed:
            return
        await self.transport.request(
            "unsubscribe_spots", {"symbolId": [spec.symbol_id]}
        )
        self._subscribed.remove(spec.symbol_id)
        self._sides.pop(spec.symbol_id, None)

    async def _events(self):
        try:
            await self._events_inner()
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            depth = getattr(self, '_depth', None)
            operations=[]
            if depth is not None:operations.append(depth.invalidate)
            if self.transport is not None:operations.append(self.transport.halt)
            operations.append(lambda:self.session.fail(error))
            await _cleanup_after_failure(self,error,*operations)
            raise

    async def _events_inner(self):
        while True:
            event = await self.transport.next_event()
            if event["payload_type"] == 2155:
                await self._depth.event(event)
                continue
            if event["payload_type"] != 2131:
                continue
            payload = event["payload"]
            sid = integer(payload["symbolId"])
            if sid not in self._subscribed:
                continue
            spec = self.contracts[sid]
            received = integer(event["received_wall_ns"])
            if integer(payload.get("ctidTraderAccountId", 0)) != self._account_id:
                raise ValueError("Spot account differs from bound account")
            if getattr(getattr(self, "options", None), "read_only", False):
                self._observation_quote(spec, event, received)
                continue
            if "timestamp" not in payload:
                continue
            source = integer(payload["timestamp"])
            if source <= 0 or source < self._last_source_ts:
                continue
            self._last_source_ts = source
            timestamp = source * 1000000
            sides = self._sides.setdefault(sid, {})
            for side in ("bid", "ask"):
                if side in payload:
                    raw = integer(payload[side])
                    if raw <= 0:
                        raise ValueError("Invalid nonpositive spot price")
                    if side not in sides or timestamp >= sides[side][0]:
                        sides[side] = (timestamp, Decimal(raw) / 100000)
            if not all(s in sides for s in ("bid", "ask")):
                continue
            bid, ask = sides["bid"][1], sides["ask"][1]
            if bid > ask:
                raise ValueError("Crossed cTrader quote")
            # Spot protocol carries no size. Zero denotes unavailable quoted size.
            self._handle_data(
                QuoteTick(
                    spec.instrument.id,
                    price(bid, spec),
                    price(ask, spec),
                    Quantity.from_str("0"),
                    Quantity.from_str("0"),
                    timestamp,
                    received,
                )
            )

    def _observation_quote(self, spec, event, received):
        if integer(self.transport.epoch) != self._observation_epoch:
            raise ValueError("cTrader quote connection epoch changed")
        sid, payload = spec.symbol_id, event["payload"]
        monotonic = integer(event["received_mono_ns"])
        if not 0 < received < 2**64 or not 0 < monotonic or monotonic < self._last_received_mono.get(sid, 0):
            raise ValueError("Invalid native cTrader quote receive clocks")
        self._last_received_mono[sid] = monotonic
        source = integer(payload["timestamp"]) * 1_000_000 if "timestamp" in payload else None
        if source is not None and not 0 < source < 2**64:
            raise ValueError("Invalid native cTrader quote source clock")
        sides = self._sides.setdefault(sid, {})
        updated = False
        for side in ("bid", "ask"):
            if side not in payload:
                continue
            raw = integer(payload[side])
            if raw <= 0:
                raise ValueError("Invalid nonpositive spot price")
            prior = sides.get(side)
            if prior is not None and prior[0] is not None and source is not None and source < prior[0]:
                continue
            sides[side] = (source, raw)
            updated = True
        if not updated or len(sides) != 2:
            return
        bid_source, bid = sides["bid"]
        ask_source, ask = sides["ask"]
        if bid > ask:
            return
        source = min(bid_source, ask_source) if None not in (bid_source, ask_source) else None
        fields = dict(source_utc_ns=source, source_session=self._observation_session, decision_ready=True)
        missing = {"source_utc_ns": "Source did not provide a timestamp for both sides"} if source is None else {}
        instrument_id = spec.instrument.id
        self._observation("quote", instrument_id, source or 0, received, fields, missing)
        bid_price, ask_price = (
            Price.from_str(format(Decimal(value) / 100_000, ".5f")) for value in (bid, ask)
        )
        self._handle_data(QuoteTick(instrument_id, bid_price, ask_price, Quantity.from_str("0"),
                                    Quantity.from_str("0"), source or 0, received))

    def _observation(self, kind, instrument_id, ts_event, ts_init, fields, missing=None):
        if not getattr(getattr(self, "options", None), "read_only", False):
            return
        value = ObservationMetadata(kind, (str(instrument_id),), ts_event, ts_init, fields, missing or {})
        self._handle_data(value.as_nautilus_data())

    async def _request_bars(self, request):
        instrument_id = request.bar_type.instrument_id
        spec = self._spec(instrument_id)
        limit = request.limit
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("A cTrader bar request needs a limit between 1 and 1000")
        now = self.clock.timestamp_ns()
        end = request.end_ns if request.end_ns is not None else now
        if not 0 < end // 1_000_000 <= 2_147_483_646_000:
            raise ValueError("cTrader trendbar clock falls outside supported bounds")
        epoch = self.transport.epoch
        try:
            period, _, _ = trendbar_period(request.bar_type)
        except NotImplementedError:
            supplements = [ObservationMetadata(
                "history", (str(instrument_id), str(request.bar_type)), end, now,
                {"status": "unsupported", "reason": "This interval is unavailable from the source", "complete": False}, {},
            )]
            bars = []
        else:
            response = await self.transport.request("trendbars", {
                "symbolId": spec.symbol_id, "period": period, "toTimestamp": end // 1_000_000, "count": limit,
            })
            await self.transport.check_epoch(epoch)
            now = self.clock.timestamp_ns()
            bars, supplements = trendbar_response(request, spec, response, end_ns=end, received_ns=now)
        self._handle_response(BarsResponse(
            self.client_id, request.bar_type, bars, request.request_id, now, start=request.start,
            end=request.end, params={"observation_metadata": [value.to_dict() for value in supplements]},
        ))

    async def _subscribe_book_deltas(self, command):
        await self._depth.subscribe(command, 'deltas')

    async def _unsubscribe_book_deltas(self, command):
        await self._depth.unsubscribe(command, 'deltas')

    async def _subscribe_book_depth(self, command):
        await self._depth.subscribe(command, 'depth')

    async def _unsubscribe_book_depth(self, command):
        await self._depth.unsubscribe(command, 'depth')

    async def _subscribe_instruments(self, command):
        for spec in self.contracts.values():
            self._handle_instrument(spec.instrument)

    async def _subscribe_instrument(self, command):
        self._handle_instrument(self._spec(command.instrument_id).instrument)

    async def _subscribe_instrument_status(self, command):
        await self.instrument_status.subscribe(self._spec(command.instrument_id))

    async def _unsubscribe_instrument_status(self, command):
        await self.instrument_status.unsubscribe(self._spec(command.instrument_id))
