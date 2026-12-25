"""Validate the MT5 quote journal and project bounded recovery evidence."""

from decimal import Decimal
import re

from ..observation_metadata import ObservationMetadata
from .broker_clock import MT5BrokerClock, ReplayCalibration
from .gateway import MT5GatewayError


QUOTE_FIELDS = frozenset({
    "event", "symbol", "session", "sequence", "time_msc", "bid", "ask",
    "decision_ready", "gateway_received_ns",
})
MAX_REPLAY_PAGE = 128
EA_CLOCK_FIELDS = frozenset({"copy_ticks_us", "ea_emit_us"})
IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,128}", re.ASCII)
WIRE_PRICE = re.compile(r"[0-9]{1,18}(?:\.[0-9]{1,16})?", re.ASCII)


def validate_quote(row, symbol):
    if not isinstance(row, dict):
        raise MT5GatewayError("PROTOCOL_ERROR", "Invalid original MT5 quote")
    keys = row.keys()
    if (not QUOTE_FIELDS <= keys or not keys <= QUOTE_FIELDS | EA_CLOCK_FIELDS
            or row["event"] != "quote" or row["symbol"] != symbol
            or not isinstance(row["session"], str) or not IDENTIFIER.fullmatch(row["session"])
            or type(row["sequence"]) is not int or not 0 < row["sequence"] < 2**64
            or type(row["time_msc"]) is not int or not 0 < row["time_msc"] < 2**64 // 1_000_000
            or type(row["gateway_received_ns"]) is not int or not 0 < row["gateway_received_ns"] < 2**64
            or type(row["decision_ready"]) is not bool
            or any(type(row[key]) is not int or not 0 <= row[key] < 2**64 for key in keys & EA_CLOCK_FIELDS)
            or any(not isinstance(row[key], str) or not WIRE_PRICE.fullmatch(row[key]) for key in ("bid", "ask"))
            or not 0 < Decimal(row["bid"]) <= Decimal(row["ask"])):
        raise MT5GatewayError("PROTOCOL_ERROR", "Invalid original MT5 quote")


def quote_cursor(value):
    if (not isinstance(value, dict) or value.keys() != {"session", "sequence"}
            or not isinstance(value["session"], str) or not IDENTIFIER.fullmatch(value["session"])
            or type(value["sequence"]) is not int or not 0 < value["sequence"] < 2**64):
        raise ValueError("An exact MT5 quote resume cursor is required")
    return value["session"], value["sequence"]


class QuoteRecovery:
    def __init__(self, contract, emit, cursor=None):
        self.contract = contract
        self.symbol = contract.instrument.id.symbol.value
        self.reference = (str(contract.instrument.id),)
        self.emit = emit
        self.cursor = cursor
        self.clock = MT5BrokerClock()
        self.replay = ReplayCalibration()
        self.clock_session = None
        self.received_live = False

    async def subscribe(self, gateway):
        if self.cursor is None:
            await gateway.subscribe(self.symbol)
            return
        while True:
            session, sequence = self.cursor
            ack = await gateway.request("subscribe", {
                "symbols": [self.symbol], "execution": False,
                "resume_after": {"session": session, "sequence": sequence},
            })
            if not isinstance(ack, dict) or ack.get("execution") is not False:
                raise MT5GatewayError("PROTOCOL_ERROR", "Invalid MT5 quote resume response")
            page = ack.get("replay", [])
            if not isinstance(page, list) or len(page) > MAX_REPLAY_PAGE:
                raise MT5GatewayError("PROTOCOL_ERROR", "Invalid bounded MT5 replay page")
            if not page:
                active = ack.get("active_ea_symbols")
                if ack.get("symbols") == [self.symbol] and isinstance(active, list) and self.symbol in active:
                    return
                raise MT5GatewayError("EA_UNAVAILABLE", "The exact MT5 symbol has no active EA")
            if ack.get("symbols") != []:
                raise MT5GatewayError("PROTOCOL_ERROR", "MT5 replay cannot overlap live delivery")
            for index, row in enumerate(page):
                self.receive(row, consecutive=index > 0, replay=True)

    def receive(self, row, *, consecutive=None, replay=False):
        validate_quote(row, self.symbol)
        session, sequence = row["session"], row["sequence"]
        received = row["gateway_received_ns"]
        gap = None
        require_consecutive = self.received_live if consecutive is None else consecutive
        if self.cursor is not None:
            previous, last = self.cursor
            if session != previous or sequence != last + 1:
                # A live gap makes the caller resubscribe from its cursor so the journal can fill it. A hole inside a
                # replay page is already what the journal retained (the rows are gone), so it is reported the same
                # way as any other gap: a gap frame, not a protocol error that kills the reader.
                if require_consecutive and not replay:
                    error = MT5GatewayError("QUOTE_GAP", "MT5 quote stream is not contiguous")
                    # Bounded, non-secret evidence for the collector's health diagnostics (identifiers and counters only).
                    error.diagnostic = {
                        "previous_session": previous, "next_session": session,
                        "previous_sequence": last, "next_sequence": sequence,
                        "missing": (sequence - last - 1) if session == previous else None,
                    }
                    raise error
                if session == previous and sequence <= last:
                    raise MT5GatewayError("PROTOCOL_ERROR", "MT5 quote cursor did not advance")
                gap = dict(stream="quote", previous_session=previous, next_session=session)
                if session == previous:
                    gap.update(missing_from=last + 1, missing_to=sequence - 1)
        if session != self.clock_session:
            self.clock = MT5BrokerClock()
            self.clock_session = session
        utc_ns = None
        try:
            if self.clock.observe(row) and self.clock.ready:
                utc_ns = self.clock.utc_ns(row["time_msc"] * 1_000_000)
        except MT5GatewayError as error:
            if error.code != "CLOCK_UNVERIFIED":
                raise
            self.clock = MT5BrokerClock()
        replayed = self.replay.utc_ns(row)
        if utc_ns is None:
            utc_ns = replayed
        tick = self.contract.quote(row, utc_timestamp_ns=utc_ns or 0, collector=True)
        fields = dict(source_session=session, source_sequence=sequence,
                      decision_ready=row["decision_ready"], source_utc_ns=utc_ns,
                      source_wall_time_ns=row["time_msc"] * 1_000_000)
        for wire, field in (("copy_ticks_us", "source_copy_us"), ("ea_emit_us", "source_emit_us")):
            if wire in row:
                fields[field] = row[wire]
        missing = {"source_utc_ns": "broker clock not calibrated"} if utc_ns is None else {}
        if gap is not None:
            self.emit(ObservationMetadata("gap", self.reference, 0, received, gap, {}).as_nautilus_data())
        self.emit(ObservationMetadata("quote", self.reference, tick.ts_event, received,
                                      fields, missing).as_nautilus_data())
        self.emit(tick)
        self.cursor = session, sequence
        self.received_live |= not replay
