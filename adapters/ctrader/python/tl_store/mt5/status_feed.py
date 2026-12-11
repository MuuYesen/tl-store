"""Pushes Nautilus ``InstrumentStatus`` for subscribed MT5 symbols from the session table and trade mode."""

import asyncio
import logging

from nautilus_trader.model import InstrumentStatus, MarketStatusAction

from .gateway import MT5GatewayError
from .market_status import NS, session_window, status_at

LOG = logging.getLogger(__name__)
POLL_SECONDS = 30
RETRY_SECONDS = 5


class InstrumentStatusFeed:
    """Owned by the data client. The current state is pushed on every subscribe (so also after a reconnect), then
    again at each session boundary and whenever the periodic refresh of the report changes the derived state."""

    def __init__(self, client, request, poll_seconds=POLL_SECONDS, retry_seconds=RETRY_SECONDS):
        self.client = client
        self.request = request  # async (symbol) -> gateway symbol_sessions report
        self.poll_ns = int(poll_seconds * NS)
        self.retry_ns = int(retry_seconds * NS)
        self.reports = {}  # symbol -> latest report
        self.active = set()
        self.last = {}  # symbol -> (StatusSnapshot, pushed InstrumentStatus)
        self.task = None
        self._wake = asyncio.Event()

    def fields(self, instrument_id):
        """Generic ``instrument_status`` log fields of the latest pushed state (adds ``next_open_ns``), or None."""
        for name, (snapshot, status) in self.last.items():
            if self.client._mt5_contracts[name].instrument.id == instrument_id:
                return snapshot.fields(instrument_id, status.ts_init)
        return None

    def session_window(self, symbol):
        """Real ``(sessionstart_ns, sessionend_ns)`` of the current or next trade session, or None when unknown."""
        report = self.reports.get(symbol)
        return None if report is None else session_window(report, self.client.clock.timestamp_ns())

    async def subscribe(self, symbol):
        self.active.add(symbol)
        await self._refresh(symbol)
        self._publish(symbol, force=True)
        if self.task is None or self.task.done():
            self.task = self.client.create_task(self._loop(), "mt5-instrument-status")
        self._wake.set()

    async def unsubscribe(self, symbol):
        self.active.discard(symbol)
        self.last.pop(symbol, None)
        self.reports.pop(symbol, None)

    async def shutdown(self):
        task, self.task = self.task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.active.clear()
        self.last.clear()
        self.reports.clear()

    async def _refresh(self, symbol):
        """Read the report; an unavailable one keeps the last known table, or none (state NONE) when never read."""
        try:
            self.reports[symbol] = await self.request(symbol)
            return True
        except asyncio.CancelledError:
            raise
        except MT5GatewayError as error:
            LOG.warning("MT5 instrument status report unavailable (%s)", error.code)
        return False

    def _publish(self, symbol, force=False):
        now = self.client.clock.timestamp_ns()
        report = self.reports.get(symbol)
        snapshot = status_at(report, now) if report is not None else status_at({}, now)
        key = (snapshot.action, snapshot.reason, snapshot.is_trading, snapshot.is_quoting)
        previous = self.last.get(symbol)
        if not force and previous is not None:
            old = previous[0]
            if key == (old.action, old.reason, old.is_trading, old.is_quoting):
                self.last[symbol] = (snapshot, previous[1])
                return None
        status = InstrumentStatus(
            self.client._mt5_contracts[symbol].instrument.id,
            getattr(MarketStatusAction, snapshot.action),
            snapshot.ts_event,
            now,
            snapshot.reason,
            snapshot.trading_event,
            snapshot.is_trading,
            snapshot.is_quoting,
            None,
        )
        self.last[symbol] = (snapshot, status)
        self.client._handle_data(status)
        return status

    def _next_wake_ns(self, polled):
        step = self.retry_ns if any(name not in self.reports for name in self.active) else self.poll_ns
        boundaries = [s.next_change_ns for name in self.active if (s := self.last.get(name, (None,))[0]) is not None
                      and s.next_change_ns is not None]
        return min([polled + step, *boundaries])

    async def _loop(self):
        polled = self.client.clock.timestamp_ns()
        while True:
            now = self.client.clock.timestamp_ns()
            delay = max(self._next_wake_ns(polled) - now, 0) / NS
            self._wake.clear()
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=delay + 0.001)
            except asyncio.TimeoutError:
                pass
            now = self.client.clock.timestamp_ns()
            step = self.retry_ns if any(name not in self.reports for name in self.active) else self.poll_ns
            if now - polled >= step:
                for symbol in sorted(self.active):
                    await self._refresh(symbol)
                polled = self.client.clock.timestamp_ns()
            for symbol in sorted(self.active):
                self._publish(symbol)
