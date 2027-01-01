"""Exact MT5 market submission and broker-confirmed trade facts."""

import asyncio
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, field, replace
from decimal import Decimal
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import sys
import time

from nautilus_trader.model import AssetClass, ClientOrderId

from .gateway import GatewayProfile, MT5Gateway, MT5GatewayError
from .market_data import MT5Contract, number


LOG = logging.getLogger(__name__)


# MT5 market orders must explicitly request a native wire filling policy.
FILLINGS = {"FOK": (1, 0), "IOC": (2, 1)}
SIDES = {"BUY": 0, "SELL": 1}
TERMINAL_STATES = {2: "CANCELED", 4: "FILLED", 5: "REJECTED", 6: "EXPIRED"}
# An unavailable, ambiguous or unfamiliar broker response is an unknown outcome.
DEFINITIVE_REFUSALS = frozenset({10004, 10006, 10013, 10014, 10015, 10016, 10017,
                                 10018, 10019, 10020, 10021, 10026, 10027, 10030})
ACKNOWLEDGED = frozenset({10008, 10009, 10010})
# TRADE_RETCODE_TIMEOUT and broker/terminal outcomes with no decisive retcode: verify via history.
UNDETERMINED_RETCODES = frozenset({10012, 10031})
CANCEL_REFUSALS = DEFINITIVE_REFUSALS | {10023, 10029, 10035}
WORKING_ORDER_STATES = {1, 3}  # PLACED or PARTIAL

RECOVERY_STATE_NAME = "pending-recovery-wait.json"
RECOVERY_BASE_DELAY_S = 60
RECOVERY_MAX_DELAY_S = 900
RECOVERY_POLL_S = 5
RECOVERY_REMIND_S = 300
_COMMENT_LIMIT = 200
ABSENCE_GRACE_NS = 300_000_000_000
WINDOW_PAD_S = 60
MAX_WINDOW_S = 31 * 86400
# Settled ledger rows only matter while the broker can still report the order (startup look-back is hours).
# They are dropped after the raw-log retention so the ledger is a sliding window, not an ever-growing file.
LEDGER_RETENTION_NS = 30 * 86_400 * 1_000_000_000
LEDGER_LEGACY_GRACE_NS = 7 * 86_400 * 1_000_000_000
LEDGER_PRUNE_INTERVAL_S = 6 * 3600
LEDGER_PRUNE_BATCH = 2000


def reclaim_free_pages(db, *, min_free_bytes=8 * 1024 * 1024, min_free_ratio=0.2):
    """Return deleted rows' pages to the filesystem (one VACUUM converts to incremental auto-vacuum). Never raises."""
    try:
        if db.in_transaction:
            return 0
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        free = db.execute("PRAGMA freelist_count").fetchone()[0]
        total = db.execute("PRAGMA page_count").fetchone()[0]
        if free * page_size < min_free_bytes or free < total * min_free_ratio:
            return 0
        if db.execute("PRAGMA auto_vacuum").fetchone()[0] != 2:
            db.execute("PRAGMA auto_vacuum = 2")
            db.execute("VACUUM")
        else:
            db.execute("PRAGMA incremental_vacuum").fetchall()
        return free - db.execute("PRAGMA freelist_count").fetchone()[0]
    except sqlite3.Error:
        return 0


def backoff_delay(failures):
    """Seconds to wait after ``failures`` consecutive failed recoveries of the same intent set."""
    if type(failures) is not int or failures < 1:
        return 0
    return min(RECOVERY_MAX_DELAY_S, RECOVERY_BASE_DELAY_S * 2 ** min(failures - 1, 16))


def pending_intents(db_path, scope):
    """Unresolved intent ids from the strategy ledger (read-only); empty when unreadable or none."""
    try:
        with closing(sqlite3.connect(f"file:{Path(db_path)}?mode=ro", uri=True, timeout=1)) as db:
            rows = db.execute(
                "SELECT intent FROM market_intents WHERE scope = ? AND pending = 1 ORDER BY intent", (scope,)
            ).fetchall()
    except (sqlite3.Error, OSError):
        return ()
    return tuple(sorted(row[0] for row in rows))


def _load_recovery_state(root):
    try:
        state = json.loads((Path(root) / RECOVERY_STATE_NAME).read_text())
        intents = tuple(state["intents"])
        if (not intents or not all(isinstance(i, str) for i in intents)
                or type(state["failures"]) is not int or not isinstance(state["last_failure"], (int, float))):
            return None
        return dict(intents=intents, failures=state["failures"], last_failure=float(state["last_failure"]))
    except (OSError, ValueError, KeyError, TypeError):
        return None


def record_recovery_failure(root, intents, now=None):
    """Count one more failed recovery; reset the count when the intent set changed. Returns the count."""
    intents = tuple(sorted(intents))
    if not intents:
        return 0
    previous = _load_recovery_state(root)
    failures = previous["failures"] + 1 if previous and previous["intents"] == intents else 1
    path = Path(root) / RECOVERY_STATE_NAME
    temporary = path.with_name(RECOVERY_STATE_NAME + ".tmp")
    try:
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as handle:
            json.dump(dict(intents=list(intents), failures=failures,
                           last_failure=time.time() if now is None else now), handle)
        os.replace(temporary, path)
    except OSError:
        pass
    return failures


def clear_recovery_wait_state(root):
    try:
        (Path(root) / RECOVERY_STATE_NAME).unlink()
    except OSError:
        pass


def _stderr(message):
    print(message, file=sys.stderr, flush=True)


def wait_if_unchanged(root, db_path, scope, *, now=time.time, sleep=time.sleep, log=None):
    """Hold startup while the same unresolved intent set already failed recovery, up to the backoff.

    Returns the seconds waited. Returns as soon as the unresolved set changes (operator reconciled),
    so a settled intent starts immediately. After the backoff elapses the caller retries the exact
    recovery once (state is kept; a failure raises the count).
    """
    log = log or _stderr
    state = _load_recovery_state(root)
    if state is None:
        return 0
    current = pending_intents(db_path, scope)
    if current != state["intents"]:
        clear_recovery_wait_state(root)
        return 0
    started = now()
    deadline = state["last_failure"] + backoff_delay(state["failures"])
    log(f"MT5 strategy waiting for manual reconciliation (intent {', '.join(current)}): execution client "
        f"stays disconnected, no order is submitted; failed {state['failures']} time(s), next recovery "
        f"attempt in {max(0, int(deadline - started))}s unless the intent is reconciled sooner")
    reminded = started
    while now() < deadline:
        sleep(RECOVERY_POLL_S)
        if pending_intents(db_path, scope) != current:
            log("MT5 strategy unresolved intent set changed; starting now")
            clear_recovery_wait_state(root)
            break
        if now() - reminded >= RECOVERY_REMIND_S:
            reminded = now()
            log(f"MT5 strategy still waiting for manual reconciliation (intent {', '.join(current)}); "
                f"next recovery attempt in {max(0, int(deadline - now()))}s")
    return now() - started


def _ack_summary(ack):
    if not isinstance(ack, dict):
        return None
    comment = ack.get("comment")
    return dict(retcode=ack.get("retcode"),
                comment=comment[:_COMMENT_LIMIT] if isinstance(comment, str) else None,
                order=ack.get("order"), deal=ack.get("deal"))


def describe_recovery_failure(intents, ack, cause):
    """One log line naming the intent, the gateway answer and what the operator must do."""
    if ack is None:
        gateway = "gateway answer: none usable"
    else:
        gateway = (f"gateway retcode={ack['retcode']} comment={ack['comment']!r} "
                   f"order={ack['order']} deal={ack['deal']}")
    reason = f"{type(cause).__name__}: {cause}" if cause is not None else "unknown"
    return (f"MT5 pending-intent recovery FAILED: intent={', '.join(intents) or 'unknown'} {gateway} "
            f"cause={reason}. Execution client stays disconnected (OUTCOME_UNKNOWN): no order is "
            f"submitted and the intent is not settled automatically. Manual broker reconciliation "
            f"required: check broker orders/deals by the intent's comment, then settle only that "
            f"intent in the strategy ledger (broker-intents.sqlite).")


def _history_rows(value):
    if not isinstance(value, list) or not all(isinstance(row, dict) for row in value):
        raise ValueError("Unexpected broker history shape")
    return value


def _should_resolve_undetermined(ack):
    if not isinstance(ack, dict) or type(ack.get("retcode")) is not int:
        return False
    code = ack["retcode"]
    if code in DEFINITIVE_REFUSALS or code in ACKNOWLEDGED:
        return False
    if code in UNDETERMINED_RETCODES:
        return True
    return ack.get("order", 0) == 0 and ack.get("deal", 0) == 0


async def resolve_undetermined(request, ack, request_key, recovery, *, now_ns=None, log=None):
    """Return ``ack`` or an equivalent verified-by-broker-history ack for an undetermined answer.

    ``recovery`` is ``(recorded_ns, clock_offset_ns)`` of the journaled intent. Never raises for a
    history problem: any doubt returns the original ack, which keeps the intent unresolved.
    """
    log = log or LOG.info
    now_ns = time.time_ns() if now_ns is None else now_ns
    if not _should_resolve_undetermined(ack):
        return ack
    native = ack.get("request")
    retcode = ack["retcode"]
    try:
        recorded_ns, offset_ns = recovery
        if type(recorded_ns) is not int or type(offset_ns) is not int:
            raise ValueError("Original broker clock was not recorded")
        symbol, client_id, magic = native["symbol"], native["comment"], native["magic"]
        start = (recorded_ns + offset_ns) / 1e9 - WINDOW_PAD_S
        end = (now_ns + offset_ns) / 1e9 + WINDOW_PAD_S
        if not 0 < end - start <= MAX_WINDOW_S:
            raise ValueError("Recovery window out of range")
        window = {"start": start, "end": end}
        orders = _history_rows(await request("history_orders", dict(window)))
        deals = _history_rows(await request("deals", dict(window)))
        mine = lambda row: (row.get("comment") == client_id and row.get("magic") == magic
                            and row.get("symbol") == symbol)
        found = [row for row in orders if mine(row)]
        found_deals = [row for row in deals if mine(row)]
        if len(found) == 1:
            ticket = found[0]["ticket"]
            if type(ticket) is not int or ticket <= 0:
                raise ValueError("Invalid broker order ticket")
            related = [row["ticket"] for row in found_deals if row.get("order") == ticket]
            if any(row.get("order") != ticket for row in found_deals):
                raise ValueError("Deals with the intent comment belong to another order")
            log(f"MT5 undetermined gateway answer (retcode={retcode}) for intent {request_key}: broker history "
                f"shows exactly one order {ticket} with the intent comment (state={found[0].get('state')}); "
                f"verifying it against the original intent")
            return dict(ack, retcode=10009, order=ticket, deal=related[0] if len(related) == 1 else 0)
        if found or found_deals:
            raise ValueError("Ambiguous broker history for the intent comment")
        if now_ns - recorded_ns < ABSENCE_GRACE_NS:
            raise ValueError("Submission too recent to treat absence from history as final")
        hello = await request("hello")
        if not isinstance(hello, dict) or hello.get("connected") is not True:
            raise ValueError("Terminal is not connected to the broker")
        if any(mine(row) for row in _history_rows(await request("orders"))):
            raise ValueError("A working order carries the intent comment")
        log(f"MT5 undetermined gateway answer (retcode={retcode}) for intent {request_key}: terminal connected, "
            f"broker order and deal history from the submission time carry no record of the intent; "
            f"recording it as not executed")
        return dict(ack, retcode=10006, order=0, deal=0)
    except Exception as error:
        log(f"MT5 undetermined gateway answer (retcode={retcode}) for intent {request_key} could not be "
            f"resolved from broker history ({type(error).__name__}: {error}); intent stays unresolved")
        return ack


def _log_and_record_recovery_failure(intent_path, scope, last_ack, cause):
    intents = pending_intents(intent_path, scope)
    LOG.error(describe_recovery_failure(intents, last_ack, cause))
    failures = record_recovery_failure(Path(intent_path).parent, intents)
    if failures > 1:
        LOG.warning(
            f"MT5 pending-intent recovery failed {failures} consecutive times for the same "
            f"intent; next start waits {backoff_delay(failures)}s (waiting for manual "
            f"reconciliation, intent {', '.join(intents)})"
        )


@dataclass(frozen=True)
class MT5ExecutionConfig:
    profile: GatewayProfile
    token: str = field(repr=False)
    margin_mode: int
    magic: int
    currency: str
    intent_path: Path
    timeout: float = 10
    confirmation_timeout: float = 5
    deviation: int = 0
    recover_owned_position: bool = False
    on_startup_positions: Callable | None = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        if not isinstance(self.profile, GatewayProfile) or not self.profile.demo:
            raise ValueError("MT5 market execution requires an explicit demo account")
        if type(self.margin_mode) is not int or self.margin_mode != 2:
            raise ValueError("MT5 market execution requires a hedging account")
        if type(self.magic) is not int or not 0 < self.magic < 2**63:
            raise ValueError("MT5 requires a positive strategy magic")
        if not isinstance(self.currency, str) or not re.fullmatch("[A-Z]{3}", self.currency):
            raise ValueError("MT5 execution requires the recorded account currency")
        if not isinstance(self.intent_path, Path) or not self.intent_path.is_absolute():
            raise ValueError("MT5 execution requires an absolute persistent intent path")
        if not 0 < self.confirmation_timeout <= 30 or type(self.deviation) is not int or not 0 <= self.deviation <= 100:
            raise ValueError("Invalid MT5 execution bounds")


@dataclass(frozen=True)
class MT5Fill:
    trade_id: int
    position_id: int
    quantity: Decimal
    price: Decimal
    commission: Decimal
    time_ns: int


@dataclass(frozen=True)
class MT5MarketOutcome:
    status: str
    order_id: int | None
    time_ns: int | None
    fills: tuple[MT5Fill, ...] = ()
    retcode: int | None = None
    accepted_ns: int | None = None


@dataclass
class _LiveMarketReceipt:
    symbol: str
    client_id: str
    magic: int
    on_placed: Callable
    ticket: int | None = None
    placed: dict[int, int] = field(default_factory=dict)
    published: bool = False
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    cancel_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    cancel_sent: bool = False
    cancel_unknown: bool = False
    terminal_observed: bool = False

    def observe(self, event):
        ticket = event.get("order")
        if (event.get("symbol") != self.symbol or type(ticket) is not int or ticket <= 0
                or (self.ticket is not None and ticket != self.ticket)):
            return
        if (event.get("transaction_type") in (0, 1)  # ORDER_ADD or ORDER_UPDATE
                and type(event.get("transaction_type")) is int
                and type(event.get("order_state")) is int and event["order_state"] == 1
                and event.get("client_order_id") == self.client_id
                and type(event.get("magic")) is int and event["magic"] == self.magic):
            stamp = event.get("time_setup_msc")
            if type(stamp) is int and 0 < stamp < 2**64 // 1_000_000:
                broker_ns = timestamp(stamp)
                if len(self.placed) < 8 or ticket in self.placed or ticket == self.ticket:
                    previous = self.placed.setdefault(ticket, broker_ns)
                    if previous != broker_ns:
                        raise MT5GatewayError("CLOCK_CONFLICT", "MT5 order placement clock changed")
                    self.publish_placed()
        if ticket == self.ticket:
            self.changed.set()

    def publish_placed(self):
        if not self.published and self.ticket in self.placed:
            self.on_placed(self.ticket, self.placed[self.ticket])
            self.published = True


class MT5PreSendError(MT5GatewayError):
    """The gateway failed before the intent was journaled, so nothing reached the broker."""


class DuplicateMT5Intent(ValueError):
    """The client ID already exists in the persistent intent journal."""


def positive_id(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("Invalid authoritative MT5 identifier")
    return value


def timestamp(value):
    if type(value) is not int or not 0 < value < 2**64 // 1_000_000:
        raise ValueError("Invalid authoritative MT5 millisecond timestamp")
    return value * 1_000_000


class MT5MarketExecution:
    """Serialize exact market intents. Any unresolved intent latches across restarts."""

    def __init__(self, config, *, broker_clock=None):
        self.config = config
        self.broker_clock = broker_clock
        self._clock_ready = asyncio.Event()
        self._clock_error = None
        self.gateway = MT5Gateway(config.profile, config.token, readonly=False, timeout=config.timeout)
        # Old configs already know the server; discovery fills the same value after hello.
        self._scope = (f"{config.profile.server}:{config.profile.login}"
                       if config.profile.server else None)
        self._db = None
        self._lock = asyncio.Lock()
        self.recovered_position = None
        self._position_times = {}
        self._contracts = {}
        self._events = None
        self._live_receipt = None
        self._next_prune = time.monotonic() + LEDGER_PRUNE_INTERVAL_S

    async def __aenter__(self):
        path = self.config.intent_path
        path.parent.mkdir(mode=0o700, exist_ok=True, parents=True)
        self._db = sqlite3.connect(path, timeout=1, isolation_level=None)
        try:
            self._db.execute("PRAGMA journal_mode = WAL")
            self._db.execute("PRAGMA synchronous = FULL")
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS market_intents ("
                "scope TEXT NOT NULL, intent TEXT NOT NULL, pending INTEGER NOT NULL, "
                "PRIMARY KEY (scope, intent))"
            )
            self._db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS one_unresolved_market_intent "
                "ON market_intents (scope) WHERE pending = 1"
            )
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS confirmed_order_bindings ("
                "scope TEXT NOT NULL, venue_ticket INTEGER NOT NULL, client_id TEXT NOT NULL, "
                "PRIMARY KEY (scope, venue_ticket), UNIQUE (scope, client_id))"
            )
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS confirmed_broker_times ("
                "scope TEXT NOT NULL, kind TEXT NOT NULL, ticket INTEGER NOT NULL, field TEXT NOT NULL, "
                "broker_ns INTEGER NOT NULL, utc_ns INTEGER NOT NULL, "
                "PRIMARY KEY (scope, kind, ticket, field))"
            )
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS market_intent_recovery ("
                "scope TEXT NOT NULL, intent TEXT NOT NULL, request TEXT NOT NULL, "
                "position_id INTEGER, recorded_ns INTEGER NOT NULL, clock_offset_ns INTEGER, "
                "PRIMARY KEY (scope, intent))"
            )
            await self.gateway.__aenter__()
            self._scope = f"{self.gateway.server}:{self.config.profile.login}"
            self.prune_settled(force=True, startup=True)
            account = self.gateway.account
            if (type(account.get("margin_mode")) is not int
                    or account["margin_mode"] != self.config.margin_mode
                    or account.get("currency") != self.config.currency
                    or account.get("trade_allowed") is not True):
                raise MT5GatewayError("ACCOUNT_MISMATCH", "Unexpected currency, margin mode or trade permission")
            self._events = asyncio.create_task(self._drain_events())
            for symbol, raw in self.gateway.instruments.items():
                self._require_linear_market(raw)
                self._contracts[symbol] = MT5Contract.from_symbol(raw, AssetClass.CRYPTOCURRENCY, 0)
                await self.gateway.subscribe(symbol, execution=True)
            await self._recover_pending()
            self.recovered_position = None
            self._position_times.clear()
            if await self.gateway.request("orders") != []:
                raise MT5GatewayError("NOT_FLAT", "MT5 startup requires zero working orders")
            positions = await self.gateway.request("positions")
            if positions != []:
                if (self.config.recover_owned_position is not True or not isinstance(positions, list)
                        or len(positions) != 1):
                    raise MT5GatewayError("NOT_FLAT", "MT5 startup inventory requires reconciliation")
                await self._recover_position(positions[0])
            if self.broker_clock is not None:
                try:
                    await asyncio.wait_for(self._clock_ready.wait(), timeout=self.config.timeout)
                except TimeoutError:
                    self.broker_clock.require_ready()
                if self._clock_error is not None:
                    raise self._clock_error
                self.broker_clock.require_ready()
            self._require_clear()
            return self
        except BaseException:
            await self.__aexit__()
            raise

    def _adopt_unstamped(self, stamp_ns):
        """Give settled rows that have no settlement time (written before the retention existed, or by hand) one."""
        self._db.execute("BEGIN IMMEDIATE")
        try:
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS ledger_settlement (scope TEXT NOT NULL, kind TEXT NOT NULL, "
                "key TEXT NOT NULL, settled_ns INTEGER NOT NULL, PRIMARY KEY (scope, kind, key))")
            self._db.execute(
                "INSERT OR IGNORE INTO ledger_settlement SELECT scope, 'intent', intent, ? FROM market_intents "
                "WHERE scope = ? AND pending = 0", (stamp_ns, self._scope))
            self._db.execute(
                "INSERT OR IGNORE INTO ledger_settlement SELECT scope, 'binding', CAST(venue_ticket AS TEXT), ? "
                "FROM confirmed_order_bindings WHERE scope = ?", (stamp_ns, self._scope))
            self._db.execute("COMMIT")
        except BaseException:
            self._db.execute("ROLLBACK")
            raise

    def prune_settled(self, *, now_ns=None, force=False, startup=False):
        """Delete settled intents, order bindings and broker times older than the ledger retention.

        Unresolved intents (pending = 1) are never touched, so the fatal-stop latch and recovery are unaffected.
        Rows without a settlement time are stamped first: at startup they retire within a week (they predate the
        retention), later ones get a full window. Returns the number of rows removed.
        """
        tick = time.monotonic()
        if not force and tick < self._next_prune:
            return 0
        self._next_prune = tick + LEDGER_PRUNE_INTERVAL_S
        now = time.time_ns() if now_ns is None else now_ns
        self._adopt_unstamped(now - (LEDGER_RETENTION_NS - LEDGER_LEGACY_GRACE_NS) if startup else now)
        cutoff = now - LEDGER_RETENTION_NS
        removed = 0
        statements = (
            ("DELETE FROM market_intents WHERE rowid IN (SELECT m.rowid FROM market_intents m JOIN ledger_settlement s "
             "ON s.scope = m.scope AND s.kind = 'intent' AND s.key = m.intent "
             "WHERE m.scope = ? AND m.pending = 0 AND s.settled_ns < ? LIMIT ?)"),
            ("DELETE FROM confirmed_order_bindings WHERE rowid IN (SELECT b.rowid FROM confirmed_order_bindings b "
             "JOIN ledger_settlement s ON s.scope = b.scope AND s.kind = 'binding' "
             "AND s.key = CAST(b.venue_ticket AS TEXT) WHERE b.scope = ? AND s.settled_ns < ? LIMIT ?)"),
            ("DELETE FROM confirmed_broker_times WHERE rowid IN (SELECT rowid FROM confirmed_broker_times "
             "WHERE scope = ? AND utc_ns < ? LIMIT ?)"),
            ("DELETE FROM ledger_settlement WHERE rowid IN (SELECT rowid FROM ledger_settlement "
             "WHERE scope = ? AND settled_ns < ? LIMIT ?)"),
        )
        for index, statement in enumerate(statements):
            while True:
                self._db.execute("BEGIN IMMEDIATE")
                try:
                    count = self._db.execute(statement, (self._scope, cutoff, LEDGER_PRUNE_BATCH)).rowcount
                    self._db.execute("COMMIT")
                except BaseException:
                    self._db.execute("ROLLBACK")
                    raise
                removed += count if index < 3 else 0
                if count < LEDGER_PRUNE_BATCH:
                    break
        if removed:
            reclaim_free_pages(self._db)
        return removed

    async def __aexit__(self, *_):
        try:
            if self._events is not None:
                self._events.cancel()
                await asyncio.gather(self._events, return_exceptions=True)
                self._events = None
            await self.gateway.close()
        finally:
            if self._db is not None:
                self._db.close()
                self._db = None

    async def _drain_events(self):
        # Native placement and changed-state signals are scoped to the one
        # pending intent. Targeted broker queries still authorize terminal fills.
        try:
            while True:
                event = await self.gateway.next_event()
                if event.get("event") == "transaction" and self._live_receipt is not None:
                    self._live_receipt.observe(event)
                if self.broker_clock is not None:
                    self.broker_clock.observe(event)
                    if self.broker_clock.ready:
                        self._clock_ready.set()
        except Exception as error:
            self._clock_error = error
            self._clock_ready.set()
            await self.gateway.close(notify_loss=True)

    def _require_clear(self):
        if self._db is None:
            raise MT5GatewayError("DISCONNECTED", "Open an exact MT5 execution session first")
        if self._db.execute(
            "SELECT 1 FROM market_intents WHERE scope = ? AND pending = 1", (self._scope,)
        ).fetchone():
            raise MT5GatewayError("OUTCOME_UNKNOWN", "An unresolved MT5 intent requires broker reconciliation")

    async def _recover_pending(self):
        pending = self._db.execute(
            "SELECT i.intent,r.request,r.position_id,r.recorded_ns,r.clock_offset_ns "
            "FROM market_intents i LEFT JOIN market_intent_recovery r USING (scope,intent) "
            "WHERE i.scope=? AND i.pending=1", (self._scope,)
        ).fetchone()
        if pending is None:
            clear_recovery_wait_state(self.config.intent_path.parent)
            return
        key, encoded, position_id, recorded_ns, offset_ns = pending
        if encoded is None:
            error = MT5GatewayError("OUTCOME_UNKNOWN", "Legacy MT5 intent requires exact broker reconciliation")
            _log_and_record_recovery_failure(self.config.intent_path, self._scope, None, error)
            raise error
        last_ack = None
        try:
            request = json.loads(encoded)
            symbol, client_id, side = request["symbol"], request["comment"], request["type"]
            lots = number(request["volume"])
            ack = await self.gateway.request("submission_outcome", {"request_key": key})
            last_ack = _ack_summary(ack)
            native = ack["request"]
            exact_fields = ("action", "symbol", "type", "magic", "comment")
            if (not isinstance(native, dict) or key != f"mt5:{self.config.profile.login}:{self.config.magic}:{client_id}"
                    or request["magic"] != self.config.magic or request["action"] != 1
                    or side not in SIDES.values() or symbol not in self._contracts or lots <= 0
                    or any(native[k] != request[k] for k in exact_fields)
                    or number(native["volume"]) != lots
                    or native.get("position", 0) != request.get("position", 0)):
                raise ValueError("Journaled MT5 receipt differs from the original intent")
            ack = await resolve_undetermined(
                self.gateway.request, ack, key, (recorded_ns, offset_ns), now_ns=time.time_ns(),
            )
            receipt = _LiveMarketReceipt(symbol, client_id, self.config.magic, lambda *_: None)
            raw = await self._confirm(ack, symbol, side, lots, position_id, receipt)
            outcome = raw
            if raw.time_ns is not None and self.broker_clock is not None:
                clock_hour_ns = 3_600_000_000_000
                if (type(offset_ns) is not int or offset_ns % clock_hour_ns
                        or abs(offset_ns) > 14 * clock_hour_ns or type(recorded_ns) is not int):
                    raise ValueError("Original broker clock was not verified")

                def recovered_utc(stamp):
                    utc_ns = stamp - offset_ns
                    if not (0 < utc_ns <= time.time_ns()
                            and recorded_ns - 30_000_000_000 <= utc_ns <= recorded_ns + 300_000_000_000):
                        raise ValueError("Broker time differs from the recorded submission clock")
                    return utc_ns
                outcome = self._map_outcome_time(raw, recovered_utc)
            self._settle(key, client_id, outcome, raw_outcome=raw if self.broker_clock is not None else None)
            clear_recovery_wait_state(self.config.intent_path.parent)
            LOG.info("Recovered MT5 submission from durable receipt and native facts (status=%s)", outcome.status)
        except (ValueError, TypeError, KeyError, sqlite3.Error, MT5GatewayError, ExceptionGroup) as error:
            _log_and_record_recovery_failure(self.config.intent_path, self._scope, last_ack, error)
            raise MT5GatewayError("OUTCOME_UNKNOWN", "Exact MT5 submission recovery is incomplete") from error

    async def _recover_position(self, pos):
        error = MT5GatewayError("UNPROVEN_POSITION", "MT5 position and settled strategy orders must reconcile")
        symbol = pos["symbol"]
        side = pos["type"]
        identifier = positive_id(pos["identifier"])
        ticket = positive_id(pos["ticket"])
        if symbol not in self._contracts or pos.get("magic") != self.config.magic or side not in (0, 1):
            raise error
        scope = {"position": identifier}
        orders = await self.gateway.request("history_orders", scope)
        deals = await self.gateway.request("deals", scope)
        if not orders or not deals:
            # No evidence is not contradicting evidence: the terminal has not loaded
            # this position's history. Refuse to start, but say so distinctly so
            # the gateway/ops can heal it instead of treating it as a foreign position.
            raise MT5GatewayError("HISTORY_UNAVAILABLE", "MT5 trade history for the open position is not loaded")
        bound = set()
        for row in orders:
            client = self.report_client_order_id(row)
            if row["position_id"] != identifier or row["symbol"] != symbol or client is None:
                raise error
            key = f"mt5:{self.config.profile.login}:{self.config.magic}:{client}"
            settled = self._db.execute("SELECT pending FROM market_intents WHERE scope=? AND intent=?",
                                       (self._scope, key)).fetchone()
            if settled != (0,) or row["ticket"] in bound:
                raise error
            bound.add(row["ticket"])
        net = Decimal(0)
        seen = set()
        update = timestamp(pos["time_update_msc"])
        for row in sorted(deals, key=lambda item: (item["time_msc"], item["ticket"])):
            deal = positive_id(row["ticket"])
            if (deal in seen or row["position_id"] != identifier or row["symbol"] != symbol
                    or row["magic"] != self.config.magic or row["order"] not in bound
                    or row["type"] not in (0, 1) or row["entry"] not in (0, 1)):
                raise error
            seen.add(deal)
            lots = number(row["volume"])
            if lots <= 0:
                raise error
            delta = lots if row["type"] == 0 else -lots
            if (row["entry"] == 0 and net * delta < 0
                    or row["entry"] == 1 and (net * delta >= 0 or lots > abs(net))):
                raise error
            net += delta
            if timestamp(row["time_msc"]) == update and self.broker_clock is not None:
                utc = self.report_source_time(update, "deal", deal, "time_msc")
                if self._position_times.setdefault((ticket, update), utc) != utc:
                    raise error
        volume = number(pos["volume"])
        if volume <= 0 or net != (volume if side == 0 else -volume):
            raise error
        self.recovered_position = (symbol, identifier, side, volume * self._contracts[symbol].contract_size)

    def report_client_order_id(self, row):
        if row.get("magic") != self.config.magic:
            return None
        ticket = positive_id(row["ticket"])
        match = self._db.execute(
            "SELECT client_id FROM confirmed_order_bindings WHERE scope = ? AND venue_ticket = ?",
            (self._scope, ticket),
        ).fetchone()
        return ClientOrderId(match[0]) if match else None

    def report_source_time(self, broker_ns, kind, ticket, field):
        match = self._db.execute(
            "SELECT broker_ns, utc_ns FROM confirmed_broker_times "
            "WHERE scope = ? AND kind = ? AND ticket = ? AND field = ?",
            (self._scope, kind, ticket, field),
        ).fetchone()
        if match is None:
            if kind == "position" and field == "time_update_msc" and (ticket, broker_ns) in self._position_times:
                return self._position_times[ticket, broker_ns]
            return self.broker_clock.historical_utc_ns(broker_ns)
        if broker_ns != match[0]:
            raise MT5GatewayError("CLOCK_CONFLICT", "Known MT5 record changed its original broker time")
        return match[1]

    def _stamp_settled(self, kind, key):
        """Best effort inside the settling transaction; an unstamped row is adopted by the next prune."""
        try:
            self._db.execute("INSERT OR REPLACE INTO ledger_settlement VALUES (?, ?, ?, ?)",
                             (self._scope, kind, key, time.time_ns()))
        except sqlite3.OperationalError:
            pass

    def _settle(self, request_key, client_id, outcome, *, raw_outcome):
        self._db.execute("BEGIN IMMEDIATE")
        try:
            if outcome.order_id is not None:
                self._db.execute("INSERT INTO confirmed_order_bindings VALUES (?, ?, ?)",
                                 (self._scope, outcome.order_id, client_id))
                self._stamp_settled("binding", str(outcome.order_id))
                if raw_outcome is not None:
                    self._save_broker_times(raw_outcome, outcome)
            if self._db.execute(
                    "UPDATE market_intents SET pending = 0 WHERE scope = ? AND intent = ? AND pending = 1",
                    (self._scope, request_key)).rowcount != 1:
                raise RuntimeError("MT5 intent result could not be durably recorded")
            self._stamp_settled("intent", request_key)
            self._db.execute("DELETE FROM market_intent_recovery WHERE scope=? AND intent=?",
                             (self._scope, request_key))
            self._db.execute("COMMIT")
        except BaseException:
            self._db.execute("ROLLBACK")
            raise

    def _save_broker_times(self, raw, utc):
        rows = [
            (self._scope, "order", raw.order_id, "time_setup_msc", raw.accepted_ns, utc.accepted_ns),
            (self._scope, "order", raw.order_id, "time_done_msc", raw.time_ns, utc.time_ns),
        ]
        rows.extend(
            (self._scope, "deal", source.trade_id, "time_msc", source.time_ns, normalized.time_ns)
            for source, normalized in zip(raw.fills, utc.fills, strict=True)
        )
        self._db.executemany("INSERT INTO confirmed_broker_times VALUES (?, ?, ?, ?, ?, ?)", rows)

    def _record(self, request_key, request, position_id, recorded_ns, offset_ns):
        self._db.execute("BEGIN IMMEDIATE")
        try:
            self._db.execute("INSERT INTO market_intents VALUES (?, ?, 1)", (self._scope, request_key))
            self._db.execute("INSERT INTO market_intent_recovery VALUES (?, ?, ?, ?, ?, ?)",
                             (self._scope, request_key, json.dumps(request), position_id, recorded_ns, offset_ns))
            self._db.execute("COMMIT")
        except BaseException as error:
            self._db.execute("ROLLBACK")
            if not isinstance(error, sqlite3.IntegrityError):
                raise
            self._require_clear()
            raise DuplicateMT5Intent("Duplicate MT5 client order ID") from error

    @staticmethod
    def _require_linear_market(raw):
        if (any(type(raw.get(key)) is not int for key in
                ("trade_calc_mode", "trade_exemode", "order_mode", "filling_mode"))
                or raw["trade_calc_mode"] not in {2, 3, 4}
                or raw["trade_exemode"] not in {2, 3}
                or not raw["order_mode"] & 1 or not raw["filling_mode"] & 3):
            raise ValueError("Broker contract does not permit qualified linear CFD market execution")

    async def _positions_with_retry(self, symbol, *, attempts=3, budget=4.0, pause=0.2):
        """Read live positions; retry transient query failures within a bounded total time."""
        deadline = asyncio.get_running_loop().time() + budget
        for attempt in range(attempts):
            try:
                if attempt == 0:
                    return await self.gateway.request("positions", {"symbol": symbol})
                async with asyncio.timeout(max(deadline - asyncio.get_running_loop().time(), 0.1)):
                    return await self.gateway.request("positions", {"symbol": symbol})
            except (MT5GatewayError, TimeoutError) as error:
                code = getattr(error, "code", "UNAVAILABLE")
                if (code not in {"UNAVAILABLE", "TIMEOUT"} or attempt == attempts - 1
                        or asyncio.get_running_loop().time() + pause >= deadline):
                    raise error if isinstance(error, MT5GatewayError) else MT5GatewayError(
                        "UNAVAILABLE", "The gateway did not answer the query") from error
                await asyncio.sleep(pause)

    async def _close_ticket(self, symbol, side, lots, position_id):
        positive_id(position_id)
        rows = await self._positions_with_retry(symbol)
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise ValueError("Invalid authoritative MT5 positions")
        positions = [row for row in rows if row.get("identifier") == position_id]
        if len(positions) != 1:
            raise ValueError("MT5 close requires an unambiguous live position identifier")
        pos = positions[0]
        if (pos.get("symbol") != symbol or type(pos.get("magic")) is not int
                or pos["magic"] != self.config.magic or type(pos.get("type")) is not int
                or pos["type"] != 1 - side):
            raise ValueError("MT5 close violates exact position ownership or side")
        if lots > number(pos["volume"]):
            raise ValueError("MT5 close quantity exceeds current position volume")
        return positive_id(pos.get("ticket"))

    async def submit(self, symbol, side, quantity, tif, client_id, *, position_id=None,
                     on_submitted=None, on_placed=None, on_confirmed=None, on_submit_response=None):
        if (not isinstance(client_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,31}", client_id)
                or side not in SIDES or tif not in FILLINGS):
            raise ValueError("Exact client order ID, market side and IOC/FOK required")
        async with self._lock:
            self._require_clear()
            if self._events.done():
                raise MT5GatewayError("DISCONNECTED", "Reconcile before reopening the MT5 session")
            try:
                if symbol not in self._contracts:
                    raise ValueError("The symbol is outside this execution session")
                lots = self._contracts[symbol].quantity_to_lots(quantity)
                raw = self.gateway.instruments[symbol]
                filling_flag, filling_code = FILLINGS[tif]
                if not raw["filling_mode"] & filling_flag:
                    raise ValueError("Broker does not support the requested filling policy")
                native_side = SIDES[side]
                request = dict(action=1, symbol=symbol, type=native_side, volume=format(lots, "f"),
                               type_filling=filling_code, type_time=0, magic=self.config.magic,
                               deviation=self.config.deviation, comment=client_id)
                if position_id is not None:
                    request["position"] = await self._close_ticket(symbol, native_side, lots, position_id)
                request_key = f"mt5:{self.config.profile.login}:{self.config.magic}:{client_id}"
                offset_ns = self.broker_clock.verified_offset_ns() if self.broker_clock is not None else None
            except MT5PreSendError:
                raise
            except MT5GatewayError as error:
                # Failed before the intent was journaled and before any send: provably not sent.
                raise MT5PreSendError(error.code, str(error)) from error
            self._record(request_key, request, position_id, time.time_ns(), offset_ns)
            try:
                if on_submitted is not None:
                    on_submitted()
                before_send = time.time_ns()
                def publish_placed(ticket, broker_ns):
                    if on_placed is not None:
                        on_placed(ticket, self._live_utc(broker_ns, before_send))

                receipt = _LiveMarketReceipt(symbol, client_id, self.config.magic, publish_placed)
                self._live_receipt = receipt
                params = {"request_key": request_key, "request": request}
                if on_submit_response is not None:
                    params["with_receipt_provenance"] = True
                reply = await self.gateway.request("send", params)
                if (on_submit_response is not None and isinstance(reply, dict)
                        and reply.get("receipt_provenance") == "native"
                        and type(reply.get("retcode")) is int and reply["retcode"] in ACKNOWLEDGED
                        and type(reply.get("order")) is int and reply["order"] > 0
                        and type(reply.get("deal", 0)) is int and reply.get("deal", 0) >= 0):
                    # The strategy's submit clock uses the same process monotonic domain.
                    monotonic = (time.clock_gettime_ns(time.CLOCK_MONOTONIC)
                                 if hasattr(time, "CLOCK_MONOTONIC") else time.monotonic_ns())
                    observed_at = time.time_ns()
                    try:
                        on_submit_response(
                            dict(client_order_id=client_id, symbol=symbol, venue_order_id=reply["order"],
                                 deal_id=reply.get("deal", 0), retcode=reply["retcode"]),
                            observed_mono_ns=monotonic, observed_ts_ns=observed_at,
                        )
                    except Exception:
                        LOG.exception("Failed to record MT5 submission response observation")
                outcome = await self._confirm(reply, symbol, native_side, lots, position_id, receipt)
                receipt.terminal_observed = True
                async with receipt.cancel_lock:
                    if receipt.cancel_unknown:
                        raise MT5GatewayError("OUTCOME_UNKNOWN", "MT5 cancellation has not been reconciled")
                    self._live_receipt = None
                    raw_outcome = None
                    if self.broker_clock is not None:
                        raw_outcome, outcome = outcome, self._normalize_outcome(outcome, before_send)
                    closed_market = outcome.status == "REJECTED" and outcome.retcode == 10018
                    if closed_market:
                        self._settle(request_key, client_id, outcome, raw_outcome=raw_outcome)
                    if on_confirmed is not None:
                        on_confirmed(outcome)
                    if not closed_market:
                        self._settle(request_key, client_id, outcome, raw_outcome=raw_outcome)
            except asyncio.CancelledError:
                await self.gateway.close(notify_loss=True)
                raise
            except Exception as error:
                await self.gateway.close(notify_loss=True)
                raise MT5GatewayError("OUTCOME_UNKNOWN", "Reconcile broker tickets before further submission") from error
            finally:
                self._live_receipt = None
            return outcome

    async def cancel(self, symbol, client_id, ticket):
        """Request removal of the exact live order for the durably pending submission.

        The original submission owns terminal history and fill projection.
        """
        receipt = self._live_receipt
        if receipt is None:
            raise ValueError("No pending MT5 submission owns this order")
        async with receipt.cancel_lock:
            if (self._live_receipt is not receipt or receipt.terminal_observed
                    or receipt.ticket != positive_id(ticket)
                    or receipt.symbol != symbol or receipt.client_id != client_id):
                raise ValueError("Cancellation does not match the pending MT5 submission")
            if receipt.cancel_sent:
                raise ValueError("MT5 cancellation was already sent for the pending order")
            rows = await self.gateway.request("orders", {"ticket": ticket})
            if (not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict)
                    or type(rows[0].get("ticket")) is not int or type(rows[0].get("magic")) is not int
                    or (rows[0].get("ticket"), rows[0].get("symbol"), rows[0].get("magic"),
                        rows[0].get("comment")) != (ticket, symbol, receipt.magic, client_id)
                    or type(rows[0].get("state")) is not int
                    or rows[0]["state"] not in WORKING_ORDER_STATES):
                raise ValueError("MT5 cancellation requires a matching native working order")
            if receipt.terminal_observed:
                raise ValueError("MT5 order is already terminal")

            request = dict(action=8, symbol=symbol, order=ticket, magic=receipt.magic, comment=client_id)
            request_key = f"mt5-cancel:{self.config.profile.login}:{receipt.magic}:{client_id}:{ticket}"
            receipt.cancel_sent = True
            try:
                reply = await self.gateway.request("send", {"request_key": request_key, "request": request})
                if (not isinstance(reply, dict) or type(reply.get("retcode")) is not int
                        or type(reply.get("order", 0)) is not int or reply.get("order", 0) not in (0, ticket)
                        or type(reply.get("deal", 0)) is not int or reply.get("deal", 0) != 0):
                    raise ValueError("MT5 returned an invalid cancellation receipt")
                code = reply["retcode"]
                if code == 10009:  # TRADE_RETCODE_DONE
                    receipt.changed.set()
                    return None
                if code in CANCEL_REFUSALS:
                    return f"MT5 refused cancellation ({code})"
                raise ValueError("MT5 returned an unclassified cancellation result")
            except MT5GatewayError as error:
                if error.code in {"EA_UNAVAILABLE", "NOT_SENT", "READ_ONLY"}:
                    return f"MT5 refused cancellation ({error.code})"
                receipt.cancel_unknown = True
                await self.gateway.close(notify_loss=True)
                raise MT5GatewayError("OUTCOME_UNKNOWN", "Reconcile the MT5 cancellation before further submission") from error
            except asyncio.CancelledError:
                receipt.cancel_unknown = True
                await self.gateway.close(notify_loss=True)
                raise
            except Exception as error:
                receipt.cancel_unknown = True
                await self.gateway.close(notify_loss=True)
                raise MT5GatewayError("OUTCOME_UNKNOWN", "Reconcile the MT5 cancellation before further submission") from error

    def _live_utc(self, source_ns, before_send):
        if self.broker_clock is None:
            return source_ns
        stamp = self.broker_clock.utc_ns(source_ns)
        if stamp < before_send - 30_000_000_000:
            raise MT5GatewayError("STALE_BROKER_FACT", "Order or deal predates the submitted intent")
        return stamp

    def _normalize_outcome(self, outcome, before_send):
        return self._map_outcome_time(outcome, lambda source_ns: self._live_utc(source_ns, before_send))

    @staticmethod
    def _map_outcome_time(outcome, to_utc):
        if outcome.time_ns is None:
            return outcome
        return replace(outcome, time_ns=to_utc(outcome.time_ns),
                       accepted_ns=to_utc(outcome.accepted_ns),
                       fills=tuple(replace(fill, time_ns=to_utc(fill.time_ns)) for fill in outcome.fills))

    async def _confirm(self, ack, symbol, side, lots, position_id, receipt):
        if not isinstance(ack, dict) or type(ack.get("retcode")) is not int:
            raise ValueError("Unknown MT5 submission response")
        code = ack["retcode"]
        if code in DEFINITIVE_REFUSALS and ack.get("order", 0) == ack.get("deal", 0) == 0:
            return MT5MarketOutcome("REJECTED", None, None, retcode=code)
        if code not in ACKNOWLEDGED:
            raise ValueError("Unclassified MT5 submission response")
        ticket = positive_id(ack.get("order"))
        receipt.ticket = ticket
        receipt.publish_placed()
        try:
            async with asyncio.timeout(self.config.confirmation_timeout):
                while True:
                    receipt.changed.clear()
                    # Both reads are keyed by the acknowledged ticket. Issue
                    # them together without adding a WebSocket round trip.
                    async with asyncio.TaskGroup() as queries:
                        order = queries.create_task(self.gateway.request("history_orders", {"ticket": ticket}))
                        deals = queries.create_task(self.gateway.request("deals", {"order": ticket}))
                    outcome = self._authoritative(ticket, symbol, side, lots, position_id, order.result(), deals.result())
                    if outcome is not None:
                        if receipt.published and receipt.placed[ticket] != outcome.accepted_ns:
                            raise MT5GatewayError("CLOCK_CONFLICT", "MT5 placement and history clocks differ")
                        expected_deal = ack.get("deal", 0)
                        if expected_deal and expected_deal not in {fill.trade_id for fill in outcome.fills}:
                            raise ValueError("Acknowledged deal is missing from authoritative fills")
                        return outcome
                    try:
                        await asyncio.wait_for(receipt.changed.wait(), .05)
                    except TimeoutError:
                        pass  # A missing notification cannot suppress authoritative reconciliation.
        except TimeoutError:
            raise ValueError("MT5 terminal order and deal facts did not arrive") from None

    def _authoritative(self, ticket, symbol, side, lots, position_id, orders, deals):
        if not isinstance(orders, list) or len(orders) > 1 or not isinstance(deals, list):
            raise ValueError("MT5 returned invalid targeted order history")
        if not orders:
            return None
        order = orders[0]
        if (order["ticket"], order["symbol"], order["type"], order["magic"]) != (
                ticket, symbol, side, self.config.magic) or number(order["volume_initial"]) != lots:
            raise ValueError("MT5 targeted order identity differs from the intent")
        status = TERMINAL_STATES.get(order["state"])
        if status is None:
            return None
        remaining = number(order["volume_current"])
        if not 0 <= remaining <= lots:
            raise ValueError("MT5 terminal order reports an invalid remaining quantity")
        expected_lots = lots - remaining
        contract = self._contracts[symbol]
        fills = {}
        filled_lots = Decimal(0)
        for deal in deals:
            if (deal["order"], deal["symbol"], deal["type"], deal["magic"], deal["entry"]) != (
                    ticket, symbol, side, self.config.magic, int(position_id is not None)):
                raise ValueError("MT5 targeted deal identity differs from the intent")
            trade = positive_id(deal["ticket"])
            position = positive_id(deal["position_id"])
            if (order["position_id"] != position or (position_id is not None and position != position_id)
                    or trade in fills):
                raise ValueError("MT5 targeted deal has a foreign position or duplicate ticket")
            volume, price = number(deal["volume"]), number(deal["price"])
            if (volume <= 0 or volume % contract.step or price <= 0
                    or price % number(str(contract.instrument.price_increment))):
                raise ValueError("MT5 deal violates broker quantity or price increments")
            filled_lots += volume
            fills[trade] = MT5Fill(trade, position, volume * contract.contract_size, price,
                                   -(number(deal["commission"]) + number(deal["fee"])),
                                   timestamp(deal["time_msc"]))
        if filled_lots > expected_lots or (status == "REJECTED" and filled_lots != 0):
            raise ValueError("MT5 order and deal quantities conflict")
        if filled_lots != expected_lots:
            return None
        if status == "FILLED" and (remaining != 0 or not fills):
            raise ValueError("MT5 filled order has no exact fill evidence")
        accepted_ns = timestamp(order["time_setup_msc"])
        terminal_ns = timestamp(order["time_done_msc"])
        if accepted_ns > terminal_ns or any(fill.time_ns < accepted_ns for fill in fills.values()):
            raise ValueError("MT5 order and deal clocks conflict")
        return MT5MarketOutcome(status, ticket, terminal_ns,
                                tuple(sorted(fills.values(), key=lambda fill: (fill.time_ns, fill.trade_id))),
                                accepted_ns=accepted_ns)
