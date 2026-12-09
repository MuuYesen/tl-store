"""Offline replay of the 2026-12-08 09:56 IC MT5 incident through tl_store.mt5.execution."""

import asyncio
import json
import logging
import sqlite3
from decimal import Decimal
from types import SimpleNamespace

import pytest

from tl_store.mt5 import execution

LOGIN, MAGIC = 53177800, 531778001
SCOPE = f"ICMarketsSC-Demo:{LOGIN}"
CLIENT = "M1796723797005005368337"
KEY = f"mt5:{LOGIN}:{MAGIC}:{CLIENT}"
SUBMITTED_NS = 1_796_723_797_020_000_000  # 09:56:37.020Z
OFFSET_NS = 7_200_000_000_000
REQUEST = {
    "action": 1,
    "symbol": "BTCUSD",
    "type": 1,
    "magic": MAGIC,
    "comment": CLIENT,
    "volume": 0.01,
    "position": 2155158554,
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
ACK = {
    "retcode": 10031,
    "comment": "Request rejected due to absence of network connection",
    "order": 0,
    "deal": 0,
    "request": REQUEST,
}


class Gateway:
    def __init__(self, orders, deals, *, fail_history=False):
        self.orders, self.deals, self.fail_history = orders, deals, fail_history

    async def request(self, operation, parameters=None):
        if operation == "submission_outcome":
            return dict(ACK)
        if operation == "hello":
            return {"connected": True}
        if operation == "orders":
            return []
        if self.fail_history and operation in ("history_orders", "deals"):
            raise OSError("gateway history unavailable")
        if operation == "history_orders":
            return [o for o in self.orders if "ticket" not in parameters or o["ticket"] == parameters["ticket"]]
        if operation == "deals":
            key = parameters.get("order")
            return [d for d in self.deals if key is None or d["order"] == key]
        raise AssertionError(operation)


def build(tmp_path, gateway):
    path = tmp_path / "broker-intents.sqlite"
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
    profile = execution.GatewayProfile("ws://mt5-gateway:18812", LOGIN, "ICMarketsSC-Demo", True, ("BTCUSD",))
    config = execution.MT5ExecutionConfig(profile, "t" * 32, 2, MAGIC, "USD", path)
    transport = execution.MT5MarketExecution(config)
    transport._db, transport.gateway = db, gateway
    transport._contracts = {
        "BTCUSD": SimpleNamespace(
            step=Decimal("0.01"),
            contract_size=Decimal(1),
            instrument=SimpleNamespace(price_increment="0.01"),
        )
    }
    return transport, path


def test_incident_replay_filled_close_settles_from_broker_facts(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr(execution.time, "time_ns", lambda: SUBMITTED_NS + 4000 * 1_000_000_000)
    transport, path = build(tmp_path, Gateway([ORDER], [DEAL]))
    with caplog.at_level(logging.INFO, logger=execution.LOG.name):
        asyncio.run(transport._recover_pending())
    db = sqlite3.connect(path)
    assert db.execute("SELECT pending FROM market_intents").fetchall() == [(0,)]
    assert db.execute("SELECT venue_ticket, client_id FROM confirmed_order_bindings").fetchall() == [
        (2155160122, CLIENT)
    ]
    assert db.execute("SELECT COUNT(*) FROM market_intent_recovery").fetchone() == (0,)
    messages = [r.getMessage() for r in caplog.records]
    assert any("retcode=10031" in line and "exactly one order 2155160122" in line for line in messages)


def test_incident_replay_no_such_order_is_recorded_as_not_executed(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr(execution.time, "time_ns", lambda: SUBMITTED_NS + 4000 * 1_000_000_000)
    transport, path = build(tmp_path, Gateway([], []))
    with caplog.at_level(logging.INFO, logger=execution.LOG.name):
        asyncio.run(transport._recover_pending())
    db = sqlite3.connect(path)
    assert db.execute("SELECT pending FROM market_intents").fetchall() == [(0,)]
    assert db.execute("SELECT COUNT(*) FROM confirmed_order_bindings").fetchone() == (0,)
    messages = [r.getMessage() for r in caplog.records]
    assert any("recording it as not executed" in line for line in messages)


def test_incident_replay_history_failure_stays_pending_with_reason_and_backoff(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr(execution.time, "time_ns", lambda: SUBMITTED_NS + 4000 * 1_000_000_000)
    transport, path = build(tmp_path, Gateway([ORDER], [DEAL], fail_history=True))
    with caplog.at_level(logging.INFO, logger=execution.LOG.name):
        with pytest.raises(execution.MT5GatewayError, match="OUTCOME_UNKNOWN"):
            asyncio.run(transport._recover_pending())
    assert sqlite3.connect(path).execute("SELECT pending FROM market_intents").fetchall() == [(1,)]
    messages = [r.getMessage() for r in caplog.records]
    failed = [line for line in messages if "recovery FAILED" in line][0]
    assert KEY in failed and "retcode=10031" in failed and "Manual broker reconciliation required" in failed
    state = execution._load_recovery_state(tmp_path)
    assert state["intents"] == (KEY,) and state["failures"] == 1
