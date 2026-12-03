"""Acknowledged spill of terminal execution evidence keeps every lookup and replay decision."""
import asyncio
import sqlite3
import tempfile
from types import MethodType, SimpleNamespace

import pytest
from nautilus_trader import model as m

from tl_store.ctrader import execution
from tl_store.ctrader.durable import DurabilityUnavailable, DurableHistory
from tl_store.ctrader.evidence import EvidenceSpill, evidence_maps, LocalOrders
from tl_store.ctrader.execution import CTraderExecutionClient

STAMP = 1795652874000
METHODS = ("_load_evidence_snapshot", "_apply_order_details", "_retained_terminal", "_spill_terminal", "_evidence_totals", "_drop_hot", "_spill_record",
           "_replay_spilled", "_prune_evidence", "_bind_evidence", "_open_evidence_spill",
           "_verify_spill_store", "_count_spilled_deals")


@pytest.fixture(autouse=True)
def mock_decode(monkeypatch):
    """Host tests run without the ctrader native decode extension."""

    def decode(kind, raw):
        if kind == "order":
            return {"order_status": int(raw["orderStatus"])}
        if kind == "deal":
            return {"deal_status": int(raw["dealStatus"]), "deal_id": int(raw["dealId"]),
                    "order_id": int(raw["orderId"]), "execution_price": raw["executionPrice"]}
        raise AssertionError(f"unexpected decode kind {kind}")

    monkeypatch.setattr(execution, "decode", decode)


def order_row(oid, status=2, cid=None):
    raw = {"orderId": oid, "positionId": 9000 + oid, "orderType": 1, "orderStatus": status, "timeInForce": 3,
           "executedVolume": 1, "executionPrice": "60000.01", "utcLastUpdateTimestamp": STAMP + oid,
           "tradeData": {"symbolId": 1, "volume": 1, "tradeSide": 1, "openTimestamp": STAMP}}
    if cid:
        raw["clientOrderId"] = cid
    return raw


def deal_row(oid, did, status=2):
    return {"dealId": did, "orderId": oid, "positionId": 9000 + oid, "symbolId": 1, "volume": 1, "filledVolume": 1,
            "tradeSide": 1, "dealStatus": status, "createTimestamp": STAMP, "executionTimestamp": STAMP + 1,
            "executionPrice": "60000.01", "commission": 1, "moneyDigits": 2}


class Admitted:
    def __init__(self, cid):
        self.client_order_id = cid
        self.instrument_id = m.InstrumentId.from_str("BTCUSD.CTRADER")
        self.side = m.OrderSide.BUY
        self.quantity = m.Quantity.from_str("0.01")


def client(directory=None, *, bound=100000, hot=4, batch=2, max_bytes=64 * 1024 * 1024):
    c = SimpleNamespace(options=SimpleNamespace(max_history_records=bound, expected_login=123,
                                                evidence_spill_dir=directory, evidence_hot_terminal=hot,
                                                evidence_spill_batch=batch, evidence_spill_max_bytes=max_bytes),
                        _terminal_rows={}, _pending_recovery=set(), _spilled_deals=0,
                        _spill=EvidenceSpill(None, hot_terminal=1, batch=1))
    for name in METHODS:
        setattr(c, name, MethodType(getattr(CTraderExecutionClient, name), c))
    c._bind_evidence()
    if directory is not None:
        c._open_evidence_spill()
        c._bind_evidence()
    return c


def admit(c, oid, *, status=2, deals=1, reducing=False):
    cid = f"C{oid}"
    raw = order_row(oid, status, None if reducing else cid)
    c._orders[oid] = raw
    if reducing:
        c._venue_clients[oid] = cid
    c._local[cid] = Admitted(cid)
    c._accepted.add(cid)
    by = {}
    for n in range(deals):
        did = oid * 10 + n
        by[did] = deal_row(oid, did)
        c._filled[(oid, did)] = None
    c._deals.update(by)
    c._deals_by_order[oid] = by
    if status in (2, 3, 4, 5):
        c._terminal[oid] = {2: m.OrderStatus.FILLED, 3: m.OrderStatus.REJECTED,
                            4: m.OrderStatus.EXPIRED, 5: m.OrderStatus.CANCELED}[status]
    c._prune_evidence()


def view(c, oids):
    out = {}
    for oid in oids:
        cid = f"C{oid}"
        out[oid] = dict(order=c._orders.get(oid), by_order=c._deals_by_order.get(oid),
                        deals={did: c._deals.get(did) for did in (oid * 10, oid * 10 + 1)},
                        filled=[(oid, d) in c._filled for d in (oid * 10, oid * 10 + 1)],
                        terminal=c._terminal.get(oid), venue=c._venue_clients.get(oid),
                        accepted=cid in c._accepted, admitted=cid in c._local)
    return out


def test_spill_bounds_hot_evidence_and_preserves_every_lookup():
    with tempfile.TemporaryDirectory() as directory:
        spilled, reference = client(directory), client(None)
        for oid in range(1, 41):
            for c in (spilled, reference):
                admit(c, oid, deals=2 if oid % 7 == 0 else 1, reducing=oid % 3 == 0)
        assert len(spilled._orders.hot) <= 4 + 2 and spilled._spill.count() >= 34
        assert len(reference._orders.hot) == 40
        assert view(spilled, range(1, 42)) == view(reference, range(1, 42))
        assert list(spilled._orders) == list(reference._orders)
        assert sorted(spilled._deals) == sorted(reference._deals)
        assert spilled._evidence_totals() == (40, 40 + 5)


def test_active_and_pending_orders_are_never_spilled():
    with tempfile.TemporaryDirectory() as directory:
        c = client(directory)
        admit(c, 1, status=1)  # accepted, not terminal
        c._pending_recovery.add(2)
        admit(c, 2)
        for oid in range(3, 30):
            admit(c, oid)
        assert 1 in c._orders.hot and 2 in c._orders.hot
        assert c._spill.record(1) is None and c._spill.record(2) is None


def test_failed_acknowledgement_evicts_nothing():
    with tempfile.TemporaryDirectory() as directory:
        c = client(directory)

        def refuse(records):
            raise DurabilityUnavailable("disk full")

        c._spill.store.put_many = refuse
        for oid in range(1, 20):
            admit(c, oid)
        assert len(c._orders.hot) == 19 and c._spill.count() == 0
        assert c._spill.error == "disk full"
    with tempfile.TemporaryDirectory() as directory:
        tiny = client(directory, max_bytes=4096)
        for oid in range(1, 20):
            admit(tiny, oid)
        assert len(tiny._orders.hot) == 19 and tiny._spill.error


def report(oid, status="FILLED", side=m.OrderSide.BUY, qty="0.01"):
    return SimpleNamespace(instrument_id=m.InstrumentId.from_str("BTCUSD.CTRADER"), order_side=side,
                           quantity=m.Quantity.from_str(qty), order_status=getattr(m.OrderStatus, status),
                           client_order_id=m.ClientOrderId(f"C{oid}"))


def test_late_report_for_spilled_order_replays_or_fails_closed():
    with tempfile.TemporaryDirectory() as directory:
        c = client(directory)
        for oid in range(1, 20):
            admit(c, oid)
        record = c._spill.record(1)
        assert record is not None
        c._orders[1] = order_row(1, 2, "C1")  # transient hot copy written by apply
        c._replay_spilled(1, record, report(1), [deal_row(1, 10)])
        assert 1 not in c._orders.hot and c._orders[1] == order_row(1, 2, "C1")
        c._orders[1] = order_row(1, 2, "C1")
        c._replay_spilled(1, record, report(1), [deal_row(1, 10)])  # exact duplicate is legal
        with pytest.raises(RuntimeError, match="requires reconciliation"):
            c._replay_spilled(1, record, report(1), [deal_row(1, 10), deal_row(1, 11)])
        bumped = deal_row(1, 10)
        bumped["executionPrice"] = "59999.00"
        with pytest.raises(ValueError, match="Conflicting authoritative deal"):
            c._replay_spilled(1, record, report(1), [bumped])
        with pytest.raises(ValueError, match="Conflicting terminal"):
            c._replay_spilled(1, record, report(1, "CANCELED"), [deal_row(1, 10)])
        with pytest.raises(ValueError, match="differs from admitted"):
            c._replay_spilled(1, record, report(1, side=m.OrderSide.SELL), [deal_row(1, 10)])


METHODS += ("_reset_snapshot_evidence", "evidence_spill_health")


def reconnect(c, snapshot):
    """The evidence steps of CTraderExecutionClient._connect, in order."""
    c._open_evidence_spill()
    c._bind_evidence()
    c._reset_snapshot_evidence()
    c._load_evidence_snapshot(snapshot)


def test_total_bound_and_reconnect_match_memory_semantics():
    with tempfile.TemporaryDirectory() as directory:
        c, reference = client(directory, bound=10), client(None, bound=10)
        for oid in range(1, 30):
            admit(c, oid)
            admit(reference, oid)
        assert c._evidence_totals() == reference._evidence_totals() == (10, 10)
        assert sorted(c._orders) == sorted(reference._orders)
        assert "C1" not in c._local and "C1" not in reference._local
        spilled_before = c._spill.count()
        deals_before = c._spilled_deals
        for client_ in (c, reference):
            reconnect(client_, {"orders": [], "deals": [], "close_bindings": {}})
        assert c._spill.count() == spilled_before
        assert c._spilled_deals == deals_before
        # The baseline reset of snapshot-derived maps still happens on reconnect.
        assert len(c._orders.hot) == 0


@pytest.mark.parametrize("spill", [False, True])
def test_reconnect_keeps_fill_dedupe_gates_for_hot_and_spilled_orders(spill):
    with tempfile.TemporaryDirectory() as directory:
        c = client(directory if spill else None, hot=4, batch=2)
        for oid in range(1, 21):
            admit(c, oid, deals=2 if oid % 4 == 0 else 1)
        hot_oid = 20
        assert (not spill) or 1 not in c._orders.hot
        snapshot = {"orders": [order_row(o) for o in (1, hot_oid)],
                    "deals": [deal_row(1, 10), deal_row(hot_oid, hot_oid * 10), deal_row(hot_oid, hot_oid * 10 + 1)],
                    "close_bindings": {}}
        reconnect(c, snapshot)
        for oid in (1, hot_oid):
            cid = f"C{oid}"
            assert (oid, oid * 10) in c._filled, "fill gate lost on reconnect"
            assert cid in c._accepted, "accepted gate lost on reconnect"
            assert c._terminal.get(oid) == m.OrderStatus.FILLED
        assert f"C{hot_oid}" in c._local.hot
        assert "C1" in c._local  # spilled admission is still known
        assert (c._local.get("C1") is None) == spill
        # a second reconnect with identical replay changes nothing
        gates = (sorted(c._filled.hot), sorted(c._accepted.hot))
        reconnect(c, snapshot)
        assert (sorted(c._filled.hot), sorted(c._accepted.hot)) == gates


def test_crash_after_commit_before_hot_drop_loses_nothing_and_does_not_double_count(tmp_path):
    first = client(str(tmp_path), hot=2, batch=1)
    for oid in range(1, 9):
        admit(first, oid)
    # Simulate a crash between the durable commit and the in-memory drop: the record is
    # committed while the hot copy is still present.
    committed = [oid for oid in range(1, 9) if oid not in first._orders.hot]
    assert committed
    record = first._spill.record(committed[0])
    first._orders.hot[committed[0]] = record["order"]
    first._spill.store.close()
    first._spill.store = None
    second = client(str(tmp_path), hot=2, batch=1)
    assert second._spill.count() == len(committed)
    assert (committed[0], committed[0] * 10) in second._filled
    assert second._spill.record(committed[0])["order"] == record["order"]


def test_new_process_reopens_spill_without_resetting_acknowledged_records():
    with tempfile.TemporaryDirectory() as directory:
        first = client(directory)
        for oid in range(1, 25):
            admit(first, oid, deals=2 if oid % 5 == 0 else 1)
        saved_orders = first._spill.count()
        saved_deals = first._spilled_deals
        assert saved_orders > 0 and saved_deals > 0
        first._spill.store.close()
        first._spill.store = None
        second = client(directory)
        assert second._spill.count() == saved_orders
        assert second._spilled_deals == saved_deals


@pytest.mark.parametrize("remove_alias", [False, True])
def test_corrupt_spill_alias_rejects_reopen_instead_of_silent_clear(remove_alias):
    with tempfile.TemporaryDirectory() as directory:
        c = client(directory, hot=1, batch=1)
        for oid in (1, 2, 3):
            admit(c, oid)
        assert c._spill.order_for_deal(20) == 2
        path = c._spill.store.path
        c._spill.store.close()
        c._spill.store = None
        db = sqlite3.connect(path)
        if remove_alias:
            changed = db.execute("DELETE FROM aliases WHERE ns='deal' AND alias='20'")
        else:
            changed = db.execute("UPDATE aliases SET key='1' WHERE ns='deal' AND alias='20'")
        assert changed.rowcount == 1
        db.commit()
        db.close()
        with pytest.raises(RuntimeError, match="reopen verification"):
            client(directory)


def test_store_identity_and_single_owner():
    with tempfile.TemporaryDirectory() as directory:
        path = f"{directory}/h.sqlite"
        store = DurableHistory(path, identity="a")
        with pytest.raises(RuntimeError, match="already owned"):
            DurableHistory(path, identity="a")
        store.put("order", 1, {"x": 1})
        store.close()
        with pytest.raises(ValueError, match="identity mismatch"):
            DurableHistory(path, identity="b")
        again = DurableHistory(path, identity="a")
        assert again.get("order", 1) == {"x": 1}
        again.close()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main([__file__, "-q"]))



def test_duplicate_cold_report_does_not_duplicate_hot_rows_when_native_order_is_cached(tmp_path):
    c = client(str(tmp_path))
    for oid in range(1, 20):
        admit(c, oid)
    assert 1 not in c._orders.hot
    before = c._evidence_totals()
    prepared_report = report(1)
    prepared_report.client_order_id = "C1"
    c.cache = SimpleNamespace(order=lambda _cid: Admitted("C1"))
    existing = deal_row(1, 10)
    detail = {"order": order_row(1, 2, "C1"), "deal": [existing]}

    asyncio.run(c._apply_order_details(1, detail, prepared=({}, {10: existing}, prepared_report)))
    assert c._evidence_totals() == before
    assert 1 not in c._orders.hot

    late = deal_row(1, 11)
    with pytest.raises(RuntimeError, match="requires reconciliation"):
        asyncio.run(c._apply_order_details(1, detail, prepared=({}, {10: existing, 11: late}, prepared_report)))
    assert c._evidence_totals() == before
    assert 11 not in c._deals



def test_restart_snapshot_does_not_reload_acknowledged_evidence_into_memory(tmp_path):
    first = client(str(tmp_path), hot=1, batch=1)
    for oid in (1, 2, 3):
        admit(first, oid, reducing=True)
    first._spill.store.close()

    restored = client(str(tmp_path), hot=1, batch=1)
    snapshot = {
        "orders": [order_row(1), order_row(3)],
        "deals": [deal_row(1, 10), deal_row(3, 30)],
        "close_bindings": {"1": "C1", "3": "C3"},
    }
    restored._load_evidence_snapshot(snapshot)
    assert list(restored._orders.hot) == [3]
    assert list(restored._deals.hot) == [30]
    assert list(restored._venue_clients.hot) == [3]
    assert restored._venue_clients[1] == "C1"
    assert restored._evidence_totals() == (3, 3)
    restored._spill.store.close()


def test_restart_rejects_conflicting_snapshot_for_cold_deal(tmp_path):
    c = client(str(tmp_path), hot=1, batch=1)
    admit(c, 1)
    admit(c, 2)
    changed_deal = dict(deal_row(1, 10), executionPrice="59999.00")
    with pytest.raises(ValueError, match="snapshot conflicts with cold deal"):
        c._load_evidence_snapshot({"orders": [order_row(1, cid="C1")], "deals": [changed_deal]})
    assert c._spill.record(1)["deals"]["10"] == deal_row(1, 10)
    assert 10 not in c._deals.hot
    c._spill.store.close()



def test_orders_that_can_receive_late_fills_keep_native_projection_hot(tmp_path):
    c = client(str(tmp_path), hot=1, batch=1)
    for oid, status in enumerate((5, 4, 3, 2, 2), 1):
        admit(c, oid, status=status)
    assert {1, 2, 3}.issubset(c._orders.hot)
    assert all(c._local.hot.get(f"C{oid}") is not None for oid in (1, 2, 3))
    assert c._spill.record(4) is not None
    c._spill.store.close()



def test_cold_replay_cannot_rebind_client_order_id(tmp_path):
    c = client(str(tmp_path), hot=1, batch=1)
    admit(c, 1, reducing=True)
    admit(c, 2)
    wrong = report(1)
    wrong.client_order_id = m.ClientOrderId("different")
    with pytest.raises(ValueError, match="client order binding"):
        c._replay_spilled(1, c._spill.record(1), wrong, [deal_row(1, 10)])
    assert c._venue_clients[1] == "C1"
    c._spill.store.close()



def test_late_cold_deal_ignores_unprojected_wire_metadata(tmp_path):
    c = client(str(tmp_path), hot=1, batch=1)
    admit(c, 1)
    admit(c, 2)
    original = deal_row(1, 10)
    replay = dict(original, utcLastUpdateTimestamp=STAMP + 100)
    c._load_evidence_snapshot({"orders": [order_row(1, cid="C1")], "deals": [replay]})
    c._replay_spilled(1, c._spill.record(1), report(1), [replay])
    assert c._deals[10] == original
    assert 10 not in c._deals.hot
    c._spill.store.close()


def _heap_slope(c, first, second, third):
    """KiB of Python heap retained per admitted order between two later checkpoints."""
    import gc
    import tracemalloc

    tracemalloc.start()
    try:
        marks = {}
        for oid in range(1, third + 1):
            admit(c, oid, deals=1)
            if oid in (second, third):
                gc.collect()
                marks[oid] = tracemalloc.get_traced_memory()[0]
    finally:
        tracemalloc.stop()
    return (marks[third] - marks[second]) / (third - second) / 1024


def test_spilled_adapter_retention_is_flat_while_plain_history_grows_per_order():
    with tempfile.TemporaryDirectory() as directory:
        spilled = client(directory, hot=64, batch=16)
        slope = _heap_slope(spilled, 0, 1500, 4500)
        spilled._spill.store.close()
    plain = client(None)
    baseline = _heap_slope(plain, 0, 1500, 4500)
    print(f"ADAPTER_KIB_PER_ORDER spill={slope:.3f} plain={baseline:.3f}")
    assert baseline > 1.0
    assert slope < 0.25, slope


def test_budget_exhausted_keeps_every_read_and_recovers_when_space_returns(tmp_path, caplog):
    c = client(str(tmp_path), hot=2, batch=1, max_bytes=12 * 1024)
    reference = client(None)
    with caplog.at_level("ERROR"):
        for oid in range(1, 61):
            admit(c, oid)
            admit(reference, oid)
    health = c.evidence_spill_health()
    assert health["state"] == "degraded" and health["error"]
    assert len([r for r in caplog.records if "SPILL_DEGRADED" in r.getMessage()]) == 1
    # Nothing was lost while degraded: reads and reconcile views equal plain memory history.
    assert view(c, range(1, 62)) == view(reference, range(1, 62))
    assert sorted(c._orders) == sorted(reference._orders)
    assert c._evidence_totals() == reference._evidence_totals()
    c._spill.store.max_bytes = 64 * 1024 * 1024
    admit(c, 100)
    assert c.evidence_spill_health()["state"] == "ok"
    assert view(c, range(1, 62)) == view(reference, range(1, 62))


def test_freed_pages_do_not_count_against_the_budget(tmp_path):
    store = DurableHistory(str(tmp_path / "h.sqlite"), identity="x", max_bytes=256 * 1024)
    payload = {"blob": "x" * 2000}
    for round_ in range(6):  # repeated fill/delete cycles far exceed the budget in total bytes
        store.put_many([("order", f"{round_}-{n}", payload, ()) for n in range(40)])
        store.delete("order", [f"{round_}-{n}" for n in range(40)])
    assert store.size_bytes() < 256 * 1024
    store.put_many([("order", "after", payload, ())])
    store.close()


def test_reopen_verification_and_counts_stream_without_materializing_the_table(tmp_path):
    first = client(str(tmp_path), hot=2, batch=1)
    for oid in range(1, 40):
        admit(first, oid, deals=2 if oid % 3 == 0 else 1)
    deals = first._spilled_deals
    first._spill.store.close()
    first._spill.store = None
    store = DurableHistory(first._spill.store and "" or str(tmp_path / "execution-evidence-123.sqlite"),
                           identity="ctrader-execution-evidence:123")
    real = store._db.execute
    fetches = []

    class Spy:
        def __init__(self, cursor):
            self.cursor = cursor

        def fetchall(self):
            rows = self.cursor.fetchall()
            fetches.append(len(rows))
            return rows

        def __getattr__(self, name):
            return getattr(self.cursor, name)

        def __iter__(self):
            return iter(self.cursor)

    class Db:
        def __getattr__(self, name):
            return getattr(store._db_real, name)

        def execute(self, *args):
            return Spy(real(*args))

    store._db_real, store._db = store._db, Db()
    probe = SimpleNamespace(_verify_spill_store=None)
    verify = MethodType(CTraderExecutionClient._verify_spill_store, probe)
    verify(store)
    assert MethodType(CTraderExecutionClient._count_spilled_deals, probe)(store) == deals
    assert max(fetches) <= 256, fetches
    store._db = store._db_real
    store.close()


class Live(Admitted):
    status = m.OrderStatus.FILLED
    trade_ids = ()


def connected_client(directory, monkeypatch):
    """A client whose real `_connect` runs against a scripted session and transport."""
    c = client(directory, hot=4, batch=2)
    c._connect = MethodType(CTraderExecutionClient._connect, c)
    emitted = []
    for name in ("generate_order_filled", "generate_order_accepted", "generate_order_rejected",
                 "generate_order_canceled", "generate_order_expired"):
        setattr(c, name, lambda *a, _n=name, **k: emitted.append(_n))
    snapshot = {"trader": {"trader": {"ctidTraderAccountId": 1, "traderLogin": 123, "depositAssetId": 1}},
                "orders": [], "deals": [], "close_bindings": {}, "reconcile": {"position": []}}

    class Transport:
        async def snapshot(self, *_):
            return snapshot

    class Session:
        async def acquire(self, execution):
            return Transport()

    async def no_contracts(*_):
        return {}

    async def no_funds():
        return None

    async def no_disconnect():
        return None

    monkeypatch.setattr(execution, "load_contracts", no_contracts)
    c.session = Session()
    c.clock = SimpleNamespace(timestamp_ns=lambda: 0)
    c.options.live = False
    c.options.history_lookback_ms = 1
    c.options.require_flat_on_connect = False
    c.options.economics = None
    c.contracts = {}
    c._events = c._recovery_loop = lambda: asyncio.sleep(0)
    c._handle_instrument = lambda spec: None
    c._refresh_funds = no_funds
    c._disconnect = no_disconnect
    c.create_task = lambda coro, name: (coro.close(), name)[1]
    c._tasks = []
    c._ready = False
    return c, snapshot, emitted


@pytest.mark.parametrize("spilled", [False, True])
def test_real_connect_then_replay_never_reemits_fills_or_acceptances(tmp_path, monkeypatch, spilled):
    c, snapshot, emitted = connected_client(str(tmp_path), monkeypatch)
    for oid in range(1, 21):
        admit(c, oid)
    oid = 1 if spilled else 20
    assert (oid in c._orders.hot) is (not spilled)
    snapshot["orders"] = [order_row(oid, 2, f"C{oid}")]
    snapshot["deals"] = [deal_row(oid, oid * 10)]
    snapshot["close_bindings"] = {}

    asyncio.run(c._connect())  # the real reconnect path, twice
    asyncio.run(c._connect())
    assert c._ready

    row = deal_row(oid, oid * 10)
    detail = {"order": order_row(oid, 2, f"C{oid}"), "deal": [row]}
    c.cache = SimpleNamespace(order=lambda cid: Live(str(cid)))
    asyncio.run(c._apply_order_details(oid, detail, prepared=({}, {oid * 10: row}, report(oid))))
    assert emitted == [], emitted
    assert (oid, oid * 10) in c._filled
