"""The strategy ledger is a sliding window: settled rows expire, pending intents never do."""
import sqlite3
import time

from tl_store.mt5 import execution as ex

DAY_NS = 86_400 * 1_000_000_000
SCOPE = "srv:1"


class Ledger(ex.MT5MarketExecution):
    def __init__(self, path):
        self._db = sqlite3.connect(path, isolation_level=None)
        self._scope = SCOPE
        self._next_prune = 0.0


def legacy_ledger(path):
    db = sqlite3.connect(path, isolation_level=None)
    for ddl in (
        "CREATE TABLE market_intents (scope TEXT NOT NULL, intent TEXT NOT NULL, pending INTEGER NOT NULL, PRIMARY KEY (scope, intent))",
        "CREATE TABLE confirmed_order_bindings (scope TEXT NOT NULL, venue_ticket INTEGER NOT NULL, client_id TEXT NOT NULL, "
        "PRIMARY KEY (scope, venue_ticket), UNIQUE (scope, client_id))",
        "CREATE TABLE confirmed_broker_times (scope TEXT NOT NULL, kind TEXT NOT NULL, ticket INTEGER NOT NULL, field TEXT NOT NULL, "
        "broker_ns INTEGER NOT NULL, utc_ns INTEGER NOT NULL, PRIMARY KEY (scope, kind, ticket, field))",
    ):
        db.execute(ddl)
    return db


def test_legacy_settled_rows_retire_within_a_week_and_pending_rows_stay(tmp_path):
    path = tmp_path / "broker-intents.sqlite"
    db = legacy_ledger(path)
    db.executemany("INSERT INTO market_intents VALUES (?, ?, ?)", [(SCOPE, "old", 0), (SCOPE, "pending", 1)])
    db.execute("INSERT INTO confirmed_order_bindings VALUES (?, 7, 'old')", (SCOPE,))
    db.close()
    ledger = Ledger(path)
    assert ledger.prune_settled(force=True, startup=True) == 0
    assert ledger.prune_settled(now_ns=time.time_ns() + 6 * DAY_NS, force=True) == 0
    assert ledger.prune_settled(now_ns=time.time_ns() + 8 * DAY_NS, force=True) == 2
    rows = ledger._db.execute("SELECT intent, pending FROM market_intents").fetchall()
    assert rows == [("pending", 1)]
    assert ledger._db.execute("SELECT count(*) FROM confirmed_order_bindings").fetchone()[0] == 0


def test_recent_rows_and_times_survive_and_old_times_go(tmp_path):
    path = tmp_path / "broker-intents.sqlite"
    legacy_ledger(path).close()
    ledger = Ledger(path)
    ledger._adopt_unstamped(0)
    now = time.time_ns()
    ledger._db.execute("INSERT INTO market_intents VALUES (?, 'fresh', 0)", (SCOPE,))
    ledger._db.execute("INSERT INTO market_intents VALUES (?, 'stale', 0)", (SCOPE,))
    ledger._stamp_settled('intent', 'fresh')
    ledger._db.execute("INSERT OR REPLACE INTO ledger_settlement VALUES (?, 'intent', 'stale', ?)", (SCOPE, now - 31 * DAY_NS))
    ledger._db.executemany("INSERT INTO confirmed_broker_times VALUES (?, 'deal', ?, 'time_msc', 1, ?)",
                           [(SCOPE, 1, now - 40 * DAY_NS), (SCOPE, 2, now)])
    assert ledger.prune_settled(force=True) == 2
    assert [r[0] for r in ledger._db.execute("SELECT intent FROM market_intents")] == ["fresh"]
    assert [r[0] for r in ledger._db.execute("SELECT ticket FROM confirmed_broker_times")] == [2]


def test_prune_is_rate_limited_and_idempotent(tmp_path):
    path = tmp_path / "broker-intents.sqlite"
    legacy_ledger(path).close()
    ledger = Ledger(path)
    ledger._adopt_unstamped(0)
    ledger._db.execute("INSERT INTO market_intents VALUES (?, 'stale', 0)", (SCOPE,))
    ledger._db.execute("INSERT INTO ledger_settlement VALUES (?, 'intent', 'stale', ?)", (SCOPE, time.time_ns() - 40 * DAY_NS))
    ledger._next_prune = time.monotonic() + 3600
    assert ledger.prune_settled() == 0
    assert ledger.prune_settled(force=True) == 1
    assert ledger.prune_settled(force=True) == 0
