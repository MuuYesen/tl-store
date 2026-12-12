"""cTrader schedule, holiday and trading mode mapped to Nautilus InstrumentStatus."""
import asyncio
import time
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace

from nautilus_trader.model import InstrumentId, MarketStatusAction

from tl_store.ctrader.market_status import NS, order_block_reason, status_at
from tl_store.ctrader.provider import instrument_from_wire
from tl_store.ctrader.status_feed import InstrumentStatusFeed

HOUR = 3600
FX = dict(schedule=[dict(startSecond=22 * HOUR, endSecond=5 * 86400 + 22 * HOUR)], scheduleTimeZone="UTC")


def ns(*args):
    return int(datetime(*args, tzinfo=timezone.utc).timestamp()) * NS


def days(y, m, d):
    return (datetime(y, m, d) - datetime(1970, 1, 1)).days


class Schedule(unittest.TestCase):
    def test_weekend_close_and_sunday_reopen_with_exact_boundaries(self):
        saturday = status_at(FX, ns(2026, 12, 12, 12))  # Saturday
        self.assertEqual((saturday.action, saturday.is_trading, saturday.is_quoting), ("CLOSE", False, False))
        self.assertEqual(saturday.ts_event, ns(2026, 12, 11, 22))  # Friday close
        self.assertEqual(saturday.next_open_ns, ns(2026, 12, 13, 22))
        just_before = status_at(FX, ns(2026, 12, 13, 21, 59, 59))
        self.assertEqual((just_before.action, just_before.next_open_ns), ("CLOSE", ns(2026, 12, 13, 22)))
        opened = status_at(FX, ns(2026, 12, 13, 22))
        self.assertEqual((opened.action, opened.is_trading, opened.is_quoting), ("TRADING", True, True))
        self.assertEqual((opened.ts_event, opened.next_open_ns, opened.next_change_ns), (ns(2026, 12, 13, 22), None, ns(2026, 12, 18, 22)))
        friday = status_at(FX, ns(2026, 12, 18, 22))
        self.assertEqual((friday.action, friday.ts_event), ("CLOSE", ns(2026, 12, 18, 22)))

    def test_the_week_wraps_without_a_spurious_boundary(self):
        # Mon-Sun continuous 24/7 split into per-day intervals merges into one open state at "now".
        week = dict(schedule=[dict(startSecond=d * 86400, endSecond=(d + 1) * 86400) for d in range(7)], scheduleTimeZone="UTC")
        now = ns(2026, 12, 13, 23, 30)
        state = status_at(week, now)
        self.assertEqual((state.action, state.ts_event, state.next_change_ns), ("TRADING", now, None))

    def test_wire_strings_are_accepted(self):
        wire = dict(schedule=[dict(startSecond="79200", endSecond="511200")], scheduleTimeZone="UTC", tradingMode="ENABLED")
        self.assertEqual(status_at(wire, ns(2026, 12, 14, 9)).action, "TRADING")

    def test_dst_follows_the_zone_wall_clock(self):
        # Sunday 17:00 -> Friday 17:00 New York: Friday close is 22:00 UTC in winter (EST), 21:00 UTC in summer (EDT).
        ny = dict(schedule=[dict(startSecond=17 * HOUR, endSecond=5 * 86400 + 17 * HOUR)], scheduleTimeZone="America/New_York")
        self.assertEqual(status_at(ny, ns(2026, 12, 18, 21, 59)).action, "TRADING")
        self.assertEqual(status_at(ny, ns(2026, 12, 18, 22)).action, "CLOSE")
        self.assertEqual(status_at(ny, ns(2026, 7, 10, 20, 59)).action, "TRADING")
        closed = status_at(ny, ns(2026, 7, 10, 21))
        self.assertEqual((closed.action, closed.next_open_ns), ("CLOSE", ns(2026, 7, 12, 21)))

    def test_holiday_closes_a_day_and_names_the_reason(self):
        tue = dict(FX, holiday=[dict(name="Christmas", holidayDate=days(2026, 12, 22), isRecurring=False, startSecond=0, endSecond=0)])
        inside = status_at(tue, ns(2026, 12, 22, 9))
        self.assertEqual((inside.action, inside.reason, inside.next_open_ns), ("CLOSE", "holiday: Christmas", ns(2026, 12, 23)))
        self.assertEqual(inside.ts_event, ns(2026, 12, 22))
        self.assertEqual(status_at(tue, ns(2026, 12, 21, 23, 59)).action, "TRADING")
        reopened = status_at(tue, ns(2026, 12, 23))
        self.assertEqual((reopened.action, reopened.ts_event), ("TRADING", ns(2026, 12, 23)))
        self.assertEqual(status_at(tue, ns(2027, 12, 22, 9)).action, "TRADING")  # not recurring

    def test_partial_day_holiday_in_its_own_zone_and_recurring_years(self):
        early = dict(FX, holiday=[dict(name="Early", holidayDate=days(2025, 12, 24), isRecurring=True, startSecond=13 * HOUR,
                                       endSecond=86400, scheduleTimeZone="America/New_York")])
        # 13:00 New York (EST, UTC-5) is 18:00 UTC.
        self.assertEqual(status_at(early, ns(2026, 12, 24, 17, 59)).action, "TRADING")
        closed = status_at(early, ns(2026, 12, 24, 18))
        self.assertEqual((closed.action, closed.next_open_ns), ("CLOSE", ns(2026, 12, 25, 5)))

    def test_trading_mode_halts_pauses_or_leaves_trading(self):
        now = ns(2026, 12, 14, 9)
        for mode, action, trading in (("ENABLED", "TRADING", True), ("DISABLED_WITHOUT_PENDINGS_EXECUTION", "HALT", False),
                                      ("DISABLED_WITH_PENDINGS_EXECUTION", "HALT", False), ("CLOSE_ONLY_MODE", "PAUSE", False)):
            state = status_at(dict(FX, tradingMode=mode), now)
            self.assertEqual((state.action, state.is_trading, state.is_quoting), (action, trading, True), mode)
        self.assertEqual(status_at(dict(FX, tradingMode=3), now).action, "PAUSE")
        # Schedule closure wins over the mode.
        self.assertEqual(status_at(dict(FX, tradingMode=1), ns(2026, 12, 12, 12)).action, "CLOSE")

    def test_missing_or_unreadable_schedule_is_unknown_not_closed(self):
        for bad in ({}, dict(schedule=[dict(startSecond=5, endSecond=1)]), dict(FX, scheduleTimeZone="Not/AZone"),
                    dict(FX, tradingMode="WEIRD")):
            state = status_at(bad, ns(2026, 12, 14, 9))
            self.assertEqual((state.action, state.is_trading, state.is_quoting), ("NONE", None, None))
            self.assertIsNone(order_block_reason(bad, ns(2026, 12, 14, 9), False))

    def test_fields_follow_the_generic_record_contract(self):
        state = status_at(FX, ns(2026, 12, 12, 12))
        fields = state.fields("BTCUSD.CTRADER", ns(2026, 12, 12, 12))
        self.assertEqual(set(fields), {"instrument_id", "action", "ts_event", "ts_init", "reason", "trading_event",
                                       "is_trading", "is_quoting", "next_open_ns"})
        self.assertGreater(fields["next_open_ns"], fields["ts_event"])
        self.assertTrue(hasattr(MarketStatusAction, fields["action"]))
        self.assertNotIn("next_open_ns", status_at(FX, ns(2026, 12, 14, 9)).fields("BTCUSD.CTRADER", 1))

    def test_orders_are_blocked_only_while_the_venue_would_refuse_them(self):
        closed, opened = ns(2026, 12, 12, 12), ns(2026, 12, 14, 9)
        self.assertIn("MARKET_CLOSED", order_block_reason(FX, closed, False))
        self.assertIn("MARKET_CLOSED", order_block_reason(FX, closed, True))
        self.assertIsNone(order_block_reason(FX, opened, False))
        close_only = dict(FX, tradingMode="CLOSE_ONLY_MODE")
        self.assertIsNotNone(order_block_reason(close_only, opened, False))
        self.assertIsNone(order_block_reason(close_only, opened, True))
        self.assertIsNotNone(order_block_reason(dict(FX, tradingMode=1), opened, True))


# Shapes captured from a cTrader Demo `symbol_details` reply on 2026-12-12 (JSON ints, IANA zones, Sunday week origin,
# two-minute daily breaks, holidays in their own zone, "until end of day" written as 86399).
REAL_XAUUSD = {"holiday": [{"endSecond": 86399, "holidayDate": 20811, "holidayId": 1808, "isRecurring": False, "name": "24.12.2026 Metals, XNGUSD, XTIUSD, Metals Futures - Early Close @ 20:45", "scheduleTimeZone": "Europe/Bucharest", "startSecond": 74640}, {"endSecond": 0, "holidayDate": 20819, "holidayId": 1840, "isRecurring": False, "name": "01.01.2027 Metals, XNGUSD, XTIUSD, Metals Futures - CLOSED", "scheduleTimeZone": "Europe/Bucharest", "startSecond": 0}, {"endSecond": 0, "holidayDate": 20812, "holidayId": 1818, "isRecurring": False, "name": "25.12.2026 Metals, XNGUSD, XTIUSD, Metals Futures - CLOSED", "scheduleTimeZone": "Europe/Bucharest", "startSecond": 0}], "schedule": [{"endSecond": 147540, "startSecond": 64920}, {"endSecond": 233940, "startSecond": 151320}, {"endSecond": 320340, "startSecond": 237720}, {"endSecond": 406740, "startSecond": 324120}, {"endSecond": 493020, "startSecond": 410520}], "scheduleTimeZone": "America/New_York", "tradingMode": 0}
REAL_BTCUSD = {"schedule": [{"endSecond": 61140, "startSecond": 0}, {"endSecond": 147540, "startSecond": 61500}, {"endSecond": 233940, "startSecond": 147900}, {"endSecond": 320340, "startSecond": 234300}, {"endSecond": 406740, "startSecond": 320700}, {"endSecond": 492900, "startSecond": 407100}, {"endSecond": 579540, "startSecond": 495900}, {"endSecond": 604799, "startSecond": 579900}], "scheduleTimeZone": "America/New_York", "tradingMode": 0}


class RealShapes(unittest.TestCase):
    def test_gold_closes_on_friday_reopens_sunday_and_follows_the_early_close_and_holidays(self):
        friday = status_at(REAL_XAUUSD, ns(2026, 12, 11, 22, 0))  # 17:00 New York, after the 16:57 close
        self.assertEqual((friday.action, friday.ts_event, friday.next_open_ns), ("CLOSE", ns(2026, 12, 11, 21, 57), ns(2026, 12, 13, 23, 2)))
        daily = status_at(REAL_XAUUSD, ns(2026, 12, 15, 21, 59, 30))  # inside the Tue 16:59-18:02 break
        self.assertEqual((daily.action, daily.next_open_ns), ("CLOSE", ns(2026, 12, 15, 23, 2)))
        early = status_at(REAL_XAUUSD, ns(2026, 12, 24, 18, 43))  # 13:43 New York = 20:43 Bucharest
        self.assertEqual(early.action, "TRADING")
        closed = status_at(REAL_XAUUSD, ns(2026, 12, 24, 18, 44))  # early close 20:44 Bucharest
        self.assertEqual((closed.action, closed.reason[:7], closed.ts_event), ("CLOSE", "holiday", ns(2026, 12, 24, 18, 44)))
        self.assertEqual(closed.next_open_ns, ns(2026, 12, 27, 23, 2))
        new_year = status_at(REAL_XAUUSD, ns(2027, 1, 1, 12))
        self.assertEqual(new_year.action, "CLOSE")

    def test_crypto_trades_through_the_weekend_with_only_the_daily_break(self):
        saturday = status_at(REAL_BTCUSD, ns(2026, 12, 12, 13))
        self.assertEqual((saturday.action, saturday.is_trading), ("TRADING", True))
        self.assertEqual(saturday.next_change_ns, ns(2026, 12, 12, 21, 59))


class Clock:
    def __init__(self, now):
        self.now = now

    def timestamp_ns(self):
        return self.now


class FakeClient:
    def __init__(self, detail, now):
        spec = instrument_from_wire(
            dict(symbolId=1, symbolName="BTCUSD", baseAssetId=1, quoteAssetId=2),
            dict(symbolId=1, digits=2, minVolume=1, maxVolume=1000000, stepVolume=1, **detail),
            [dict(assetId=1, name="BTC"), dict(assetId=2, name="USD")], "CRYPTOCURRENCY", 1)
        self.contracts = {1: spec}
        self.clock = Clock(now)
        self.sent = []
        self.rows = []
        self.transport = SimpleNamespace(request=self.request)
        self.tasks = []

    async def request(self, name, payload):
        assert name == "symbol_details"
        return {"symbol": self.rows}

    def _handle_data(self, value):
        self.sent.append(value)

    def create_task(self, coro, name):
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self.tasks.append(task)
        return task


class Feed(unittest.IsolatedAsyncioTestCase):
    async def test_subscribe_pushes_the_current_state_again_on_resubscribe_and_only_changes_afterwards(self):
        client = FakeClient(FX, ns(2026, 12, 12, 12))
        feed = InstrumentStatusFeed(client, poll_seconds=3600)
        spec = client.contracts[1]
        await feed.subscribe(spec)
        first = client.sent[0]
        self.assertEqual((first.action, first.is_trading, first.is_quoting), (MarketStatusAction.CLOSE, False, False))
        self.assertEqual((first.ts_event, first.ts_init), (ns(2026, 12, 11, 22), ns(2026, 12, 12, 12)))
        self.assertEqual(feed.fields(spec.instrument.id)["next_open_ns"], ns(2026, 12, 13, 22))
        feed._publish(1)
        self.assertEqual(len(client.sent), 1)  # unchanged: nothing new
        client.clock.now = ns(2026, 12, 13, 22)
        feed._publish(1)
        self.assertEqual(client.sent[-1].action, MarketStatusAction.TRADING)
        self.assertEqual(client.sent[-1].ts_event, ns(2026, 12, 13, 22))
        await feed.shutdown()
        await feed.subscribe(spec)  # reconnect: current state first
        self.assertEqual(client.sent[-1].action, MarketStatusAction.TRADING)
        self.assertEqual(len(client.sent), 3)
        await feed.shutdown()

    async def test_timer_pushes_the_transition_at_the_schedule_boundary(self):
        boundary = ns(2026, 12, 13, 22)
        origin = time.monotonic_ns()
        client = FakeClient(FX, boundary - NS // 4)
        start = client.clock.now

        class Real(Clock):
            def timestamp_ns(self):
                return start + time.monotonic_ns() - origin

        client.clock = Real(start)
        feed = InstrumentStatusFeed(client, poll_seconds=3600)
        await feed.subscribe(client.contracts[1])
        self.assertEqual(client.sent[0].action, MarketStatusAction.CLOSE)
        await asyncio.wait_for(_until(lambda: len(client.sent) == 2), 3)
        self.assertEqual((client.sent[1].action, client.sent[1].ts_event), (MarketStatusAction.TRADING, boundary))
        await feed.shutdown()

    async def test_refresh_picks_up_a_changed_trading_mode_and_a_failed_refresh_keeps_state(self):
        client = FakeClient(FX, ns(2026, 12, 14, 9))
        feed = InstrumentStatusFeed(client, poll_seconds=3600)
        await feed.subscribe(client.contracts[1])
        self.assertEqual(client.sent[-1].action, MarketStatusAction.TRADING)
        client.rows = [dict(symbolId="1", tradingMode="CLOSE_ONLY_MODE", **FX)]
        await feed.refresh()
        feed._publish(1)
        self.assertEqual((client.sent[-1].action, client.sent[-1].is_trading, client.sent[-1].is_quoting),
                         (MarketStatusAction.PAUSE, False, True))

        async def broken(name, payload):
            raise RuntimeError("down")

        client.transport = SimpleNamespace(request=broken)
        await feed.refresh()
        feed._publish(1)
        self.assertEqual(len(client.sent), 2)
        await feed.shutdown()

    async def test_unsubscribe_stops_publication_and_shutdown_cancels_the_timer(self):
        client = FakeClient(FX, ns(2026, 12, 14, 9))
        feed = InstrumentStatusFeed(client, poll_seconds=3600)
        await feed.subscribe(client.contracts[1])
        await feed.unsubscribe(client.contracts[1])
        self.assertIsNone(feed.fields(client.contracts[1].instrument.id))
        self.assertEqual(await feed.shutdown(), [])
        self.assertTrue(all(t.done() for t in client.tasks))


async def _until(check):
    while not check():
        await asyncio.sleep(0.01)


if __name__ == "__main__":
    unittest.main()
