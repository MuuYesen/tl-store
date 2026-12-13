import asyncio
import json
import logging
import sqlite3
from decimal import Decimal
from types import SimpleNamespace

import pytest

from tl_store.mt5 import execution as ex
from tl_store.mt5.gateway import GatewayProfile, MT5GatewayError

LOGIN = 53177800
MAGIC = 531778001
SCOPE = f"ICMarketsSC-Demo:{LOGIN}"
CLIENT = "M1796723797005005368337"
KEY = f"mt5:{LOGIN}:{MAGIC}:{CLIENT}"
SUBMITTED_NS = 1_796_723_797_005_000_000
OFFSET_NS = 7200 * 1_000_000_000

REQUEST = {
    "action": 1,
    "symbol": "BTCUSD",
    "type": 1,
    "magic": MAGIC,
    "comment": CLIENT,
    "volume": 0.01,
    "position": 2155158554,
}
ACK_10031 = {
    "retcode": 10031,
    "comment": "Request rejected due to absence of network connection",
    "order": 0,
    "deal": 0,
    "request": REQUEST,
}
ORDER = {
    "ticket": 2155160122,
    "symbol": "BTCUSD",
    "type": 1,
    "magic": MAGIC,
    "comment": CLIENT,
    "volume_initial": 0.01,
    "volume_current": 0.0,
    "state": 4,
    "position_id": 2155158554,
    "time_setup_msc": 1796730997106,
    "time_done_msc": 1796730997358,
}
DEAL = {
    "ticket": 1733447531,
    "order": 2155160122,
    "symbol": "BTCUSD",
    "type": 1,
    "magic": MAGIC,
    "comment": CLIENT,
    "entry": 1,
    "position_id": 2155158554,
    "volume": 0.01,
    "price": 47557.36,
    "commission": 0.0,
    "fee": 0.0,
    "time_msc": 1796730997358,
}


def ledger(path, pending=(KEY,)):
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE market_intents (scope TEXT, intent TEXT, pending INTEGER)")
    db.executemany("INSERT INTO market_intents VALUES (?, ?, 1)", [(SCOPE, key) for key in pending])
    db.commit()
    db.close()
    return path


def full_ledger(path):
    db = sqlite3.connect(path, isolation_level=None)
    for ddl in (
        "CREATE TABLE market_intents (scope TEXT NOT NULL, intent TEXT NOT NULL, pending INTEGER NOT NULL, "
        "PRIMARY KEY (scope, intent))",
        "CREATE TABLE confirmed_order_bindings (scope TEXT NOT NULL, venue_ticket INTEGER NOT NULL, "
        "client_id TEXT NOT NULL, PRIMARY KEY (scope, venue_ticket), UNIQUE (scope, client_id))",
        "CREATE TABLE confirmed_broker_times (scope TEXT NOT NULL, kind TEXT NOT NULL, ticket INTEGER NOT NULL, "
        "field TEXT NOT NULL, broker_ns INTEGER NOT NULL, utc_ns INTEGER NOT NULL, "
        "PRIMARY KEY (scope, kind, ticket, field))",
        "CREATE TABLE market_intent_recovery (scope TEXT NOT NULL, intent TEXT NOT NULL, request TEXT NOT NULL, "
        "position_id INTEGER, recorded_ns INTEGER NOT NULL, clock_offset_ns INTEGER, "
        "PRIMARY KEY (scope, intent))",
    ):
        db.execute(ddl)
    db.execute("INSERT INTO market_intents VALUES (?, ?, 1)", (SCOPE, KEY))
    db.execute(
        "INSERT INTO market_intent_recovery VALUES (?, ?, ?, 2155158554, ?, ?)",
        (SCOPE, KEY, json.dumps(REQUEST), SUBMITTED_NS, OFFSET_NS),
    )
    return db


class FakeGateway:
    def __init__(self, answers):
        self.answers, self.calls = answers, []

    async def request(self, operation, parameters=None):
        self.calls.append((operation, parameters))
        answer = self.answers[operation]
        if isinstance(answer, Exception):
            raise answer
        return answer


def make_transport(tmp_path, answers):
    path = tmp_path / "broker-intents.sqlite"
    db = full_ledger(path)
    gateway = FakeGateway(dict({"submission_outcome": ACK_10031}, **answers))
    profile = GatewayProfile("ws://mt5-gateway:18812", LOGIN, "ICMarketsSC-Demo", True, ("BTCUSD",))
    config = ex.MT5ExecutionConfig(profile, "t" * 32, 2, MAGIC, "USD", path)
    transport = ex.MT5MarketExecution(config)
    transport._db, transport.gateway = db, gateway
    transport._contracts = {
        "BTCUSD": SimpleNamespace(
            step=Decimal("0.01"),
            contract_size=Decimal(1),
            instrument=SimpleNamespace(price_increment="0.01"),
        )
    }
    return transport, path, gateway


def test_10031_with_filled_order_in_history_is_handed_over_as_acknowledged_ticket():
    lines, calls = [], []

    async def request(operation, parameters=None):
        calls.append((operation, parameters))
        return {"history_orders": [ORDER], "deals": [DEAL]}[operation]

    ack = asyncio.run(
        ex.resolve_undetermined(
            request,
            ACK_10031,
            KEY,
            (SUBMITTED_NS, OFFSET_NS),
            now_ns=SUBMITTED_NS + 600_000_000_000,
            log=lines.append,
        )
    )
    assert (ack["retcode"], ack["order"], ack["deal"]) == (10009, 2155160122, 1733447531)
    assert ack["request"] == ACK_10031["request"]
    window = calls[0][1]
    assert abs(window["start"] - (SUBMITTED_NS / 1e9 + 7200 - 60)) < 1e-3
    assert any("exactly one order 2155160122" in line and "retcode=10031" in line for line in lines)


def test_verified_absence_is_recorded_as_not_executed():
    lines = []

    async def request(operation, parameters=None):
        return {"history_orders": [], "deals": [], "hello": {"connected": True}, "orders": []}[operation]

    ack = asyncio.run(
        ex.resolve_undetermined(
            request,
            ACK_10031,
            KEY,
            (SUBMITTED_NS, OFFSET_NS),
            now_ns=SUBMITTED_NS + 600_000_000_000,
            log=lines.append,
        )
    )
    assert (ack["retcode"], ack["order"], ack["deal"]) == (10006, 0, 0)
    assert "recording it as not executed" in lines[0]


@pytest.mark.parametrize(
    "answers, now_s, reason",
    [
        ({"history_orders": RuntimeError("history unavailable"), "deals": []}, 600, "history unavailable"),
        ({"history_orders": [ORDER, dict(ORDER, ticket=5)], "deals": []}, 600, "Ambiguous"),
        ({"history_orders": [], "deals": [], "hello": {"connected": True}, "orders": []}, 100, "too recent"),
        ({"history_orders": [], "deals": [], "hello": {"connected": False}, "orders": []}, 600, "not connected"),
        ({"history_orders": [], "deals": [], "hello": {"connected": True}, "orders": [ORDER]}, 600, "working order"),
        ({"history_orders": "garbage", "deals": []}, 600, "history shape"),
        ({"history_orders": [], "deals": [dict(DEAL, order=7)]}, 600, "Ambiguous"),
    ],
)
def test_doubt_keeps_intent_unresolved_with_reason_and_backoff_state(tmp_path, caplog, monkeypatch, answers, now_s, reason):
    monkeypatch.setattr(ex.time, "time_ns", lambda: SUBMITTED_NS + now_s * 1_000_000_000)
    transport, _, _ = make_transport(tmp_path, answers)
    with caplog.at_level(logging.INFO, logger=ex.LOG.name):
        with pytest.raises(MT5GatewayError, match="OUTCOME_UNKNOWN"):
            asyncio.run(transport._recover_pending())
    messages = [record.getMessage() for record in caplog.records]
    assert any(reason in line and "stays unresolved" in line for line in messages)
    failure = [line for line in messages if "pending-intent recovery FAILED" in line][0]
    assert KEY in failure and "retcode=10031" in failure and "absence of network connection" in failure
    assert "Manual broker reconciliation required" in failure
    assert ex._load_recovery_state(tmp_path)["failures"] == 1


def test_non_zero_order_without_undetermined_retcode_is_not_rewritten():
    calls = []

    async def request(operation, parameters=None):
        calls.append(operation)
        return []

    ack = {"retcode": 10025, "comment": "unknown", "order": 42, "deal": 0, "request": REQUEST}
    resolved = asyncio.run(ex.resolve_undetermined(request, ack, KEY, (SUBMITTED_NS, OFFSET_NS)))
    assert resolved is ack and calls == []


def test_10012_timeout_with_order_ticket_verifies_via_broker_history():
    lines, calls = [], []

    async def request(operation, parameters=None):
        calls.append((operation, parameters))
        order = dict(ORDER, ticket=2168015793)
        deal = dict(DEAL, ticket=1744117387, order=2168015793)
        return {"history_orders": [order], "deals": [deal]}[operation]

    ack = {
        "retcode": 10012,
        "comment": "Request timeout",
        "order": 2168015793,
        "deal": 0,
        "request": REQUEST,
    }
    ack = asyncio.run(
        ex.resolve_undetermined(
            request,
            ack,
            KEY,
            (SUBMITTED_NS, OFFSET_NS),
            now_ns=SUBMITTED_NS + 600_000_000_000,
            log=lines.append,
        )
    )
    assert (ack["retcode"], ack["order"], ack["deal"]) == (10009, 2168015793, 1744117387)
    assert any("retcode=10012" in line for line in lines)


def test_definitive_and_acknowledged_answers_are_never_touched():
    calls = []

    async def request(operation, parameters=None):
        calls.append(operation)
        return []

    for code, order in ((10006, 0), (10009, 77)):
        ack = dict(ACK_10031, retcode=code, order=order)
        resolved = asyncio.run(ex.resolve_undetermined(request, ack, KEY, (SUBMITTED_NS, OFFSET_NS)))
        assert resolved is ack and calls == []


def test_describe_recovery_failure_handles_missing_gateway_answer():
    line = ex.describe_recovery_failure((KEY,), None, MT5GatewayError("DISCONNECTED", "gateway closed"))
    assert KEY in line
    assert "gateway answer: none usable" in line
    assert "MT5GatewayError: DISCONNECTED: gateway closed" in line
    assert "Manual broker reconciliation required" in line


def test_success_clears_state(tmp_path):
    ex.record_recovery_failure(tmp_path, (KEY,), now=1)
    transport, _, _ = make_transport(tmp_path, {"history_orders": [ORDER], "deals": [DEAL]})
    asyncio.run(transport._recover_pending())
    assert not (tmp_path / ex.RECOVERY_STATE_NAME).exists()


def test_failures_count_only_for_identical_intent_set(tmp_path):
    assert [ex.record_recovery_failure(tmp_path, (KEY,), now=1) for _ in range(3)] == [1, 2, 3]
    assert ex.record_recovery_failure(tmp_path, (KEY, "other"), now=1) == 1
    assert ex.record_recovery_failure(tmp_path, (), now=1) == 0


def test_backoff_grows_and_is_capped():
    assert [ex.backoff_delay(n) for n in (0, 1, 2, 3, 4, 5, 6, 100)] == [0, 60, 120, 240, 480, 900, 900, 900]


class Clock:
    def __init__(self, start):
        self.t = start
        self.slept = []

    def now(self):
        return self.t

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.t += seconds


def test_same_intent_set_waits_until_backoff_then_retries(tmp_path):
    db = ledger(tmp_path / "db.sqlite")
    for _ in range(3):
        ex.record_recovery_failure(tmp_path, (KEY,), now=1000)
    clock, lines = Clock(1010), []
    waited = ex.wait_if_unchanged(tmp_path, db, SCOPE, now=clock.now, sleep=clock.sleep, log=lines.append)
    assert 230 <= waited <= 240 and clock.t >= 1000 + 240
    assert f"waiting for manual reconciliation (intent {KEY})" in lines[0]
    assert (tmp_path / ex.RECOVERY_STATE_NAME).exists()


def test_reconciled_or_changed_intent_starts_immediately(tmp_path):
    db = ledger(tmp_path / "db.sqlite")
    ex.record_recovery_failure(tmp_path, (KEY,), now=1000)
    sqlite3.connect(db).execute("UPDATE market_intents SET pending = 0").connection.commit()
    clock = Clock(1001)
    assert ex.wait_if_unchanged(tmp_path, db, SCOPE, now=clock.now, sleep=clock.sleep, log=lambda _: None) == 0
    assert clock.slept == [] and not (tmp_path / ex.RECOVERY_STATE_NAME).exists()


def test_operator_reconciling_during_wait_ends_it_within_one_poll(tmp_path):
    db = ledger(tmp_path / "db.sqlite")
    for _ in range(5):
        ex.record_recovery_failure(tmp_path, (KEY,), now=1000)
    clock = Clock(1001)
    real_sleep = clock.sleep

    def sleep(seconds):
        real_sleep(seconds)
        if len(clock.slept) == 2:
            with sqlite3.connect(db) as conn:
                conn.execute("UPDATE market_intents SET pending = 0")

    ex.wait_if_unchanged(tmp_path, db, SCOPE, now=clock.now, sleep=sleep, log=lambda _: None)
    assert clock.slept == [ex.RECOVERY_POLL_S] * 2 and not (tmp_path / ex.RECOVERY_STATE_NAME).exists()


def test_normal_start_and_unreadable_state_never_wait(tmp_path):
    clock = Clock(1000)
    db = ledger(tmp_path / "db.sqlite")
    assert ex.wait_if_unchanged(tmp_path, db, SCOPE, now=clock.now, sleep=clock.sleep) == 0
    (tmp_path / ex.RECOVERY_STATE_NAME).write_text("not json")
    assert ex.wait_if_unchanged(tmp_path, db, SCOPE, now=clock.now, sleep=clock.sleep) == 0
    ex.record_recovery_failure(tmp_path, (KEY,), now=1000)
    assert ex.wait_if_unchanged(tmp_path, tmp_path / "missing.sqlite", SCOPE, now=clock.now, sleep=clock.sleep) == 0
    assert clock.slept == []
