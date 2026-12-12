"""cTrader weekly schedule, holidays and trading mode mapped to Nautilus ``InstrumentStatus`` semantics.

Pure functions over the broker's full symbol (``ProtoOASymbol``) JSON: no clock, no I/O. The data client owns timing.

Broker facts used (all from ``symbol_details``):

* ``schedule``: weekly open intervals, ``startSecond``/``endSecond`` counted from Sunday 00:00 in ``scheduleTimeZone``
  (wall-clock seconds, so a DST week is one second-count shorter/longer in UTC, never shifted by the zone offset change).
* ``holiday``: closures of one calendar day (``holidayDate`` days since 1970-01-01, optionally yearly recurring) from
  ``startSecond`` to ``endSecond`` of that day in the holiday's own (else the schedule's) zone. Both zero means all day;
  an end of 86399 (the broker's "until end of day") is read as midnight.
* ``tradingMode``: ENABLED / DISABLED_WITHOUT_PENDINGS_EXECUTION / DISABLED_WITH_PENDINGS_EXECUTION / CLOSE_ONLY_MODE.

Mapping (``MarketStatusAction`` names, same fields as Nautilus ``InstrumentStatus``):

====================================  =========  =========  ==========
state                                 action     is_trading is_quoting
====================================  =========  =========  ==========
outside schedule / on holiday         CLOSE      False      False
open, tradingMode ENABLED             TRADING    True       True
open, tradingMode DISABLED_*          HALT       False      True
open, tradingMode CLOSE_ONLY_MODE     PAUSE      False      True
schedule missing or unreadable        NONE       (unset)    (unset)
====================================  =========  =========  ==========

``ts_event`` is the broker-schedule instant the state began when it lies inside the computed horizon, else the
evaluation time. ``next_open_ns`` is only filled when the schedule says when trading resumes.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

NS = 1_000_000_000
WEEK_SECONDS = 7 * 86400
BEFORE = timedelta(days=8)
AFTER = timedelta(days=16)
MODES = {
    "ENABLED": 0,
    "DISABLED_WITHOUT_PENDINGS_EXECUTION": 1,
    "DISABLED_WITH_PENDINGS_EXECUTION": 2,
    "CLOSE_ONLY_MODE": 3,
}
MARKET_CLOSED_REASON = "MARKET_CLOSED"


def _int(value, name):
    if isinstance(value, bool):
        raise ValueError(f"{name} is not an integer")
    result = int(value)
    if str(result) != str(value):
        raise ValueError(f"{name} is not an integer")
    return result


def trading_mode(detail):
    """Broker trading mode as its integer code; an absent field is ENABLED (the wire default)."""
    value = detail.get("tradingMode")
    if value is None:
        return 0
    if isinstance(value, str) and value in MODES:
        return MODES[value]
    code = _int(value, "tradingMode")
    if code not in MODES.values():
        raise ValueError("Unknown trading mode")
    return code


def _local_to_ns(zone, naive):
    return int(naive.replace(tzinfo=zone).astimezone(timezone.utc).timestamp()) * NS


@dataclass(frozen=True)
class Schedule:
    zone: ZoneInfo
    intervals: tuple  # ((start_second, end_second), ...)
    holidays: tuple  # ((name, days, recurring, start_second, end_second, zone), ...)

    @classmethod
    def from_detail(cls, detail):
        """Parse a full symbol; None when it carries no usable weekly schedule."""
        rows = detail.get("schedule") or []
        if not rows:
            return None
        zone = ZoneInfo(detail.get("scheduleTimeZone") or "UTC")
        intervals = []
        for row in rows:
            start, end = _int(row["startSecond"], "startSecond"), _int(row["endSecond"], "endSecond")
            if not 0 <= start < end <= 2 * WEEK_SECONDS:
                raise ValueError("Invalid schedule interval")
            intervals.append((start, end))
        holidays = []
        for row in detail.get("holiday") or []:
            holiday_zone = ZoneInfo(row.get("scheduleTimeZone") or detail.get("scheduleTimeZone") or "UTC")
            start, end = _int(row.get("startSecond", 0), "startSecond"), _int(row.get("endSecond", 0), "endSecond")
            if start == 0 and end == 0:
                end = 86400
            if end == 86399:  # the broker writes "until end of day" as 23:59:59
                end = 86400
            if not 0 <= start < end <= 86400:
                raise ValueError("Invalid holiday interval")
            holidays.append((
                str(row.get("name") or "holiday")[:80],
                _int(row["holidayDate"], "holidayDate"),
                bool(row.get("isRecurring", False)),
                start,
                end,
                holiday_zone,
            ))
        return cls(zone, tuple(intervals), tuple(holidays))

    def _open_windows(self, lo, hi):
        """Merged open windows (ns, ns) overlapping [lo, hi), before holidays."""
        lo_dt = datetime.fromtimestamp(lo // NS, timezone.utc).astimezone(self.zone).replace(tzinfo=None)
        week = (lo_dt - timedelta(days=7)).replace(hour=0, minute=0, second=0, microsecond=0)
        week -= timedelta(days=(week.weekday() + 1) % 7)  # back to Sunday 00:00
        windows = []
        while _local_to_ns(self.zone, week) < hi:
            for start, end in self.intervals:
                a = _local_to_ns(self.zone, week + timedelta(seconds=start))
                b = _local_to_ns(self.zone, week + timedelta(seconds=end))
                if b > lo and a < hi:
                    windows.append((a, b))
            week += timedelta(days=7)
        return _merge(windows)

    def _closures(self, lo, hi):
        closed = []
        lo_year = datetime.fromtimestamp(lo // NS, timezone.utc).year
        hi_year = datetime.fromtimestamp(hi // NS, timezone.utc).year
        for name, days, recurring, start, end, zone in self.holidays:
            day = date(1970, 1, 1) + timedelta(days=days)
            years = range(lo_year - 1, hi_year + 2) if recurring else (day.year,)
            for year in years:
                try:
                    when = day.replace(year=year)
                except ValueError:  # 29 Feb on a common year
                    continue
                base = datetime(when.year, when.month, when.day)
                a = _local_to_ns(zone, base + timedelta(seconds=start))
                b = _local_to_ns(zone, base + timedelta(seconds=end))
                if b > lo and a < hi:
                    closed.append((a, b, name))
        return sorted(closed)

    def timeline(self, now_ns):
        """Open windows around ``now_ns`` with holiday closures removed, plus the closures themselves."""
        lo = now_ns - int(BEFORE.total_seconds()) * NS
        hi = now_ns + int(AFTER.total_seconds()) * NS
        closures = self._closures(lo, hi)
        windows = []
        for a, b in self._open_windows(lo, hi):
            cursor = a
            for c, d, _ in closures:
                if d <= cursor or c >= b:
                    continue
                if c > cursor:
                    windows.append((cursor, c))
                cursor = max(cursor, d)
            if cursor < b:
                windows.append((cursor, b))
        return _merge(windows), closures, lo, hi


def _merge(windows):
    merged = []
    for a, b in sorted(windows):
        if merged and a <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], b))
        else:
            merged.append((a, b))
    return merged


@dataclass(frozen=True)
class StatusSnapshot:
    action: str
    reason: str
    trading_event: str
    is_trading: object
    is_quoting: object
    ts_event: int
    next_open_ns: object  # int | None, only when the broker schedule gives the next opening
    next_change_ns: object  # int | None, next instant the derived state may change by schedule alone

    @property
    def market_open(self):
        return self.action != "CLOSE"

    def fields(self, instrument_id, ts_init):
        """Generic ``instrument_status`` log fields: Nautilus ``InstrumentStatus`` names plus ``next_open_ns``."""
        fields = {
            "instrument_id": str(instrument_id),
            "action": self.action,
            "ts_event": self.ts_event,
            "ts_init": ts_init,
            "reason": self.reason,
            "trading_event": self.trading_event,
        }
        for name in ("is_trading", "is_quoting"):
            if getattr(self, name) is not None:
                fields[name] = getattr(self, name)
        if self.next_open_ns is not None:
            fields["next_open_ns"] = self.next_open_ns
        return fields


def status_at(detail, now_ns):
    """Derive the instrument status at ``now_ns`` from one full broker symbol."""
    try:
        mode = trading_mode(detail)
        schedule = Schedule.from_detail(detail)
    except (ValueError, KeyError, TypeError, LookupError, OSError):
        return StatusSnapshot("NONE", "schedule unreadable", "schedule_unreadable", None, None, now_ns, None, None)
    if schedule is None:
        return StatusSnapshot("NONE", "no broker schedule", "schedule_missing", None, None, now_ns, None, None)
    windows, closures, lo, hi = schedule.timeline(now_ns)
    current = next((w for w in windows if w[0] <= now_ns < w[1]), None)
    if current is None:
        previous = [w[1] for w in windows if w[1] <= now_ns]
        started = previous[-1] if previous else None
        upcoming = [w[0] for w in windows if w[0] > now_ns]
        holiday = next((name for a, b, name in closures if a <= now_ns < b), None)
        reason = f"holiday: {holiday}" if holiday else "outside weekly schedule"
        return StatusSnapshot(
            "CLOSE", reason, "holiday" if holiday else "schedule_closed", False, False,
            started if started is not None else now_ns,
            upcoming[0] if upcoming else None,
            upcoming[0] if upcoming else None,
        )
    started = current[0] if current[0] > lo else None
    ends = current[1] if current[1] < hi else None
    ts_event = started if started is not None else now_ns
    if mode == 0:
        return StatusSnapshot("TRADING", "scheduled session open", "schedule_open", True, True, ts_event, None, ends)
    names = {1: "DISABLED_WITHOUT_PENDINGS_EXECUTION", 2: "DISABLED_WITH_PENDINGS_EXECUTION", 3: "CLOSE_ONLY_MODE"}
    action = "PAUSE" if mode == 3 else "HALT"
    return StatusSnapshot(action, "broker tradingMode " + names[mode], "trading_mode", False, True, ts_event, None, ends)


def order_block_reason(detail, now_ns, reduce_only):
    """Why a new market order must not be sent now, or None. Unknown schedule never blocks (the broker decides)."""
    snapshot = status_at(detail, now_ns)
    if snapshot.action == "CLOSE":
        return f"{MARKET_CLOSED_REASON}: {snapshot.reason}"
    if snapshot.action == "HALT" or (snapshot.action == "PAUSE" and not reduce_only):
        return f"{MARKET_CLOSED_REASON}: {snapshot.reason}"
    return None
