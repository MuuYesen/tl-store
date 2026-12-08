"""Session-local conversion of MT5 broker wall time to UTC."""

import time

from .gateway import MT5GatewayError


HOUR_MS = 3_600_000
MAX_AGE_NS = 15_000_000_000
MAX_SKEW_MS = 30_000


class MT5BrokerClock:
    def __init__(self):
        self._offset_ms = None
        self._candidate = None
        self._received_ns = 0
        self._broker_ms = 0
        self._interval_start_ms = None

    def observe(self, quote):
        if quote.get("event") != "quote" or quote.get("decision_ready") is not True:
            return False
        broker_ms, received_ns = quote.get("time_msc"), quote.get("gateway_received_ns")
        if (type(broker_ms) is not int or type(received_ns) is not int
                or not 0 < broker_ms < 2**64 // 1_000_000 or not 0 < received_ns < 2**64):
            raise MT5GatewayError("CLOCK_UNVERIFIED", "Invalid live MT5 time evidence")
        if not -1_000_000_000 <= time.time_ns() - received_ns <= MAX_AGE_NS:
            return False
        measured = broker_ms - received_ns // 1_000_000
        rounded = round(measured / HOUR_MS) * HOUR_MS
        if abs(rounded) > 14 * HOUR_MS or abs(measured - rounded) > MAX_SKEW_MS:
            raise MT5GatewayError("CLOCK_UNVERIFIED", "MT5 broker clock cannot be calibrated")
        if self._offset_ms is not None and rounded != self._offset_ms:
            raise MT5GatewayError("CLOCK_UNVERIFIED", "MT5 broker clock changed during the session")
        if received_ns < self._received_ns or broker_ms < self._broker_ms:
            return False
        if received_ns == self._received_ns or broker_ms == self._broker_ms:
            return True
        if self._candidate != rounded or received_ns - self._received_ns > MAX_AGE_NS:
            self._candidate = rounded
            self._interval_start_ms = broker_ms
            self._offset_ms = None
        else:
            self._offset_ms = rounded
        self._received_ns = received_ns
        self._broker_ms = broker_ms
        return True

    @property
    def ready(self):
        return self._offset_ms is not None and 0 <= time.time_ns() - self._received_ns <= MAX_AGE_NS

    def require_ready(self):
        if not self.ready:
            raise MT5GatewayError("CLOCK_UNVERIFIED", "Fresh MT5 clock evidence is required")

    def verified_offset_ns(self):
        self.require_ready()
        return self._offset_ms * 1_000_000

    def utc_ns(self, broker_ns):
        utc_ns = broker_ns - self.verified_offset_ns()
        if not 0 < utc_ns <= time.time_ns() + MAX_SKEW_MS * 1_000_000:
            raise MT5GatewayError("CLOCK_UNVERIFIED", "MT5 broker time is outside the calibrated UTC clock")
        return utc_ns


    def historical_utc_ns(self, broker_ns):
        self.require_ready()
        if broker_ns < self._interval_start_ms * 1_000_000:
            raise MT5GatewayError("CLOCK_UNVERIFIED", "Historical MT5 time predates the calibrated interval")
        return self.utc_ns(broker_ns)
