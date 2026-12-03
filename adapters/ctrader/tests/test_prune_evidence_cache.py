"""Bounded execution evidence: cached terminal status prunes exactly like full re-decoding."""
import copy
import random
from types import MethodType, SimpleNamespace

from tl_store.ctrader import execution
from tl_store.ctrader.evidence import EvidenceSpill
from tl_store.ctrader.execution import CTraderExecutionClient
from tl_store.ctrader.reports import decode


def row(oid, status, cid=None):
    raw = {"orderId": oid, "positionId": oid + 100000, "orderType": 1, "orderStatus": status,
           "timeInForce": 3, "executedVolume": 100, "executionPrice": "60000.01",
           "utcLastUpdateTimestamp": 1795652874000 + oid,
           "tradeData": {"symbolId": 1, "volume": 100, "tradeSide": 1, "openTimestamp": 1795652874000}}
    if cid:
        raw["clientOrderId"] = cid
    return raw


def reference_prune(self):
    """The pre-cache implementation, kept verbatim as the behavioural oracle."""
    bound = self.options.max_history_records
    if len(self._orders) > bound:
        removable = [oid for oid, row in self._orders.items()
                     if decode("order", row)["order_status"] in (2, 3, 4, 5)
                     and oid not in self._pending_recovery]
        for oid in removable[: len(self._orders) - bound]:
            cid = self._orders[oid].get("clientOrderId") or self._venue_clients.get(oid)
            self._venue_clients.pop(oid, None)
            self._orders.pop(oid, None)
            self._terminal.pop(oid, None)
            if cid:
                self._local.pop(cid, None)
                self._accepted.discard(cid)
            for did in self._deals_by_order.pop(oid, {}):
                self._deals.pop(did, None)
            self._filled = {key: d for key, d in self._filled.items() if key[0] != oid}
    if len(self._orders) > bound or len(self._deals) > bound:
        raise RuntimeError("Active execution evidence exceeds configured memory bound")


def client(bound):
    """Spill disabled: the in-memory maps must behave exactly like the previous dicts."""
    c = SimpleNamespace(options=SimpleNamespace(max_history_records=bound), _pending_recovery=set(),
                        _terminal_rows={}, _spilled_deals=0, _spill=EvidenceSpill(None, hot_terminal=1, batch=1))
    for name in ("_retained_terminal", "_spill_terminal", "_evidence_totals", "_drop_hot", "_bind_evidence"):
        setattr(c, name, MethodType(getattr(CTraderExecutionClient, name), c))
    c._bind_evidence()
    return c


def plain(c):
    for name in ("_orders", "_deals", "_deals_by_order", "_venue_clients", "_local", "_accepted", "_filled",
                 "_terminal"):
        setattr(c, name, getattr(c, name).hot)
    return c


def state(c, name):
    value = getattr(c, name)
    return getattr(value, "hot", value)


STATE = ("_orders", "_deals", "_deals_by_order", "_venue_clients", "_local", "_accepted", "_filled",
         "_terminal", "_pending_recovery")


def snapshot(c):
    return {k: copy.deepcopy(state(c, k)) if k != "_local" else sorted(state(c, k)) for k in STATE}


def outcome(fn):
    try:
        fn()
        return None
    except RuntimeError as error:
        return str(error)


def add_order(c, oid, status, rng, deals=1):
    cid = f"C{oid}" if rng.random() < 0.6 else None
    c._orders[oid] = row(oid, status, cid)
    if cid is None:
        c._venue_clients[oid] = f"V{oid}"
    key = cid or f"V{oid}"
    c._local[key] = object()
    c._accepted.add(key)
    by = {}
    for n in range(deals):
        did = oid * 10 + n
        c._deals[did] = {"dealId": did, "orderId": oid}
        by[did] = c._deals[did]
        c._filled[(oid, did)] = {"deal_id": did}
    c._deals_by_order[oid] = by
    if status in (2, 3, 4, 5):
        c._terminal[oid] = status


def test_cached_prune_matches_full_decode_on_random_lifecycles():
    for seed in range(40):
        rng = random.Random(seed)
        bound = rng.randint(1, 12)
        new, old = client(bound), plain(client(bound))
        oid = 0
        for step in range(250):
            action = rng.random()
            if action < 0.55 or not new._orders:
                oid += 1
                status = rng.choice((1, 1, 2, 2, 2, 3, 4, 5))
                deals = 2 if rng.random() < 0.08 else 1
                state = random.Random(seed * 1000 + step)
                add_order(new, oid, status, state, deals)
                add_order(old, oid, status, random.Random(seed * 1000 + step), deals)
            elif action < 0.8:
                # Lifecycle update replaces the stored row object (never mutates it).
                target = rng.choice(list(new._orders))
                status = rng.choice((1, 2, 3, 5))
                for c in (new, old):
                    c._orders[target] = dict(c._orders[target], orderStatus=status)
            else:
                target = rng.choice(list(new._orders))
                pending = rng.random() < 0.5
                for c in (new, old):
                    (c._pending_recovery.add if pending else c._pending_recovery.discard)(target)
            a = outcome(lambda: CTraderExecutionClient._prune_evidence(new))
            b = outcome(lambda: reference_prune(old))
            assert a == b, (seed, step)
            assert {k: (list(v) if isinstance(v, dict) else v) for k, v in snapshot(new).items()} == \
                   {k: (list(v) if isinstance(v, dict) else v) for k, v in snapshot(old).items()}, (seed, step)
            assert set(new._terminal_rows) <= set(new._orders)


def test_each_row_object_is_decoded_once(monkeypatch):
    calls = []
    real = execution.decode
    monkeypatch_target = execution

    def counting(kind, raw):
        calls.append(id(raw))
        return real(kind, raw)

    if monkeypatch is None:
        monkeypatch_target.decode = counting
    else:
        monkeypatch.setattr(execution, "decode", counting)
    try:
        c = client(50)
        rng = random.Random(1)
        for oid in range(1, 400):
            add_order(c, oid, 2, rng)
            CTraderExecutionClient._prune_evidence(c)
        assert len(c._orders) == 50 and len(c._deals) == 50
        # One decode per stored row object, not one per row per pruning pass.
        assert len(calls) == 399
    finally:
        if monkeypatch is None:
            monkeypatch_target.decode = real


def test_replaced_row_is_reclassified():
    c = client(1)
    rng = random.Random(2)
    add_order(c, 1, 1, rng)
    add_order(c, 2, 1, rng)
    assert outcome(lambda: CTraderExecutionClient._prune_evidence(c)) is not None
    assert set(c._orders) == {1, 2}  # accepted orders are never pruned
    c._orders[1] = dict(c._orders[1], orderStatus=2)
    assert outcome(lambda: CTraderExecutionClient._prune_evidence(c)) is None
    assert set(c._orders) == {2} and set(c._terminal_rows) <= {2}


if __name__ == "__main__":
    test_cached_prune_matches_full_decode_on_random_lifecycles()
    test_each_row_object_is_decoded_once(None)
    test_replaced_row_is_reclassified()
    print("3 passed")
