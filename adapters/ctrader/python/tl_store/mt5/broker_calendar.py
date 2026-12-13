"""ICMarkets broker server wall clock: 17:00 New York daily close, UTC+2/UTC+3."""

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

NEW_YORK = ZoneInfo("America/New_York")


def offset_at_utc(utc_seconds):
    east = datetime.fromtimestamp(utc_seconds, timezone.utc).astimezone(NEW_YORK)
    return int(east.utcoffset().total_seconds()) + 7 * 3600


def clock_candidates(wall_seconds):
    # Broker server charts close their daily candle at 17:00 New York.
    # Invert via UTC to identify repeated and skipped broker clock instants.
    return [(wall_seconds - offset, offset) for offset in (7200, 10800)
            if offset_at_utc(wall_seconds - offset) == offset]
