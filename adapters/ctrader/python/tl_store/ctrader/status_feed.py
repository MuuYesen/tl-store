"""Pushes Nautilus ``InstrumentStatus`` for subscribed cTrader symbols from the broker schedule and trading mode."""

import asyncio
import logging

from nautilus_trader.model import InstrumentStatus, MarketStatusAction

from .market_status import NS, status_at
from .provider import integer

LOG = logging.getLogger(__name__)
POLL_SECONDS = 300


class InstrumentStatusFeed:
    """Owned by the data client. The current state is pushed on every subscribe (so also after a reconnect), then
    again at each schedule boundary and whenever a periodic refresh of the broker symbol changes the derived state."""

    def __init__(self, client, poll_seconds=POLL_SECONDS):
        self.client = client
        self.poll_ns = int(poll_seconds * NS)
        self.details = {}  # symbol id -> latest full broker symbol
        self.active = set()
        self.last = {}  # symbol id -> (StatusSnapshot, pushed InstrumentStatus)
        self.task = None
        self._wake = asyncio.Event()

    def fields(self, instrument_id):
        """Generic ``instrument_status`` log fields of the latest pushed state (adds ``next_open_ns``), or None."""
        for sid, (snapshot, status) in self.last.items():
            if self.client.contracts[sid].instrument.id == instrument_id:
                return snapshot.fields(instrument_id, status.ts_init)
        return None

    async def subscribe(self, spec):
        sid = spec.symbol_id
        self.details.setdefault(sid, spec.raw_detail)
        self.active.add(sid)
        self._publish(sid, force=True)
        if self.task is None or self.task.done():
            self.task = self.client.create_task(self._loop(), "ctrader-instrument-status")
        self._wake.set()

    async def unsubscribe(self, spec):
        self.active.discard(spec.symbol_id)
        self.last.pop(spec.symbol_id, None)

    async def shutdown(self):
        errors = []
        task, self.task = self.task, None
        if task is not None:
            task.cancel()
            outcome = (await asyncio.gather(task, return_exceptions=True))[0]
            if isinstance(outcome, BaseException) and not isinstance(outcome, asyncio.CancelledError):
                errors.append(outcome)
        self.active.clear()
        self.last.clear()
        self.details.clear()
        return errors

    def _publish(self, sid, force=False):
        now = self.client.clock.timestamp_ns()
        snapshot = status_at(self.details[sid], now)
        key = (snapshot.action, snapshot.reason, snapshot.is_trading, snapshot.is_quoting)
        previous = self.last.get(sid)
        if not force and previous is not None:
            old = previous[0]
            if key == (old.action, old.reason, old.is_trading, old.is_quoting):
                self.last[sid] = (snapshot, previous[1])
                return None
        status = InstrumentStatus(
            self.client.contracts[sid].instrument.id,
            getattr(MarketStatusAction, snapshot.action),
            snapshot.ts_event,
            now,
            snapshot.reason,
            snapshot.trading_event,
            snapshot.is_trading,
            snapshot.is_quoting,
            None,
        )
        self.last[sid] = (snapshot, status)
        self.client._handle_data(status)
        return status

    async def refresh(self):
        """Re-read the broker symbols so a changed tradingMode, schedule or holiday list takes effect."""
        ids = sorted(self.active)
        if not ids:
            return
        try:
            rows = (await self.client.transport.request("symbol_details", {"symbolId": ids}))["symbol"]
        except asyncio.CancelledError:
            raise
        except Exception as error:  # a failed refresh keeps the last known state; the quote stream owns fatal errors
            LOG.warning("cTrader instrument status refresh failed: %s", error)
            return
        for row in rows:
            sid = integer(row["symbolId"])
            if sid in self.active:
                self.details[sid] = row

    def _next_wake_ns(self, now, polled):
        boundaries = [s.next_change_ns for sid in self.active if (s := self.last.get(sid, (None,))[0]) is not None
                      and s.next_change_ns is not None]
        return min([polled + self.poll_ns, *boundaries])

    async def _loop(self):
        polled = self.client.clock.timestamp_ns()
        while True:
            now = self.client.clock.timestamp_ns()
            delay = max(self._next_wake_ns(now, polled) - now, 0) / NS
            self._wake.clear()
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=delay + 0.001)
            except asyncio.TimeoutError:
                pass
            now = self.client.clock.timestamp_ns()
            if now - polled >= self.poll_ns:
                await self.refresh()
                polled = self.client.clock.timestamp_ns()
            for sid in sorted(self.active):
                self._publish(sid)
