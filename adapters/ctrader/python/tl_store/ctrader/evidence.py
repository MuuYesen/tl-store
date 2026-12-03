"""Hot execution evidence with acknowledged spill of terminal orders.

Without a spill store every map is a plain in-memory mapping (previous behavior).
With one, a terminal order that is not pending recovery and is older than the
newest `hot_terminal` terminal orders is written as one durable record; it is
removed from memory only after that write was acknowledged. Every lookup falls
back to the acknowledged record, so identity, ordering, duplicate and conflict
checks read the same facts as before. Live Nautilus order objects are never
serialized: `_local` keeps only hot objects, while CID admission membership still
sees spilled CIDs.
"""

from collections.abc import MutableMapping, MutableSet

ORDER = "order"
DEAL = "deal"
CID = "cid"
_MISSING = object()


class EvidenceSpill:
    def __init__(self, store, *, hot_terminal, batch):
        if type(hot_terminal) is not int or hot_terminal < 1 or type(batch) is not int or batch < 1:
            raise ValueError("positive hot terminal window and spill batch required")
        self.store = store
        self.hot_terminal = hot_terminal
        self.batch = batch
        self.error = None
        self._cache_key = None
        self._cache_value = None

    def record(self, oid):
        if self.store is None:
            return None
        key = str(oid)
        if self._cache_key == key:
            return self._cache_value
        value = self.store.get(ORDER, key)
        self._cache_key, self._cache_value = key, value
        return value

    def forget_cache(self):
        self._cache_key = self._cache_value = None

    def order_for_deal(self, did):
        if self.store is None:
            return None
        oid = self.store.resolve(DEAL, did)
        return None if oid is None else int(oid)

    def order_for_cid(self, cid):
        if self.store is None:
            return None
        oid = self.store.resolve(CID, cid)
        return None if oid is None else int(oid)

    def spilled_orders(self):
        if self.store is None:
            return []
        return (int(key) for key in self.store.keys(ORDER))

    def spilled_records(self):
        """Stream (order id, record) pairs one page at a time."""
        if self.store is None:
            return iter(())
        return ((int(key), record) for key, record in self.store.items(ORDER))

    def deal_count(self):
        return 0 if self.store is None else self.store.alias_count(DEAL)

    def count(self):
        return 0 if self.store is None else self.store.count(ORDER)


class SpillMap(MutableMapping):
    """Hot dict plus read-through to acknowledged order records."""

    def __init__(self, spill, read, keys, count=None):
        self.hot = {}
        self.spill = spill
        self._read = read
        self._keys = keys
        self._count = count

    def _spilled(self, key):
        if self.spill.store is None:
            return _MISSING
        return self._read(key)

    def __getitem__(self, key):
        if key in self.hot:
            return self.hot[key]
        value = self._spilled(key)
        if value is _MISSING:
            raise KeyError(key)
        return value

    def __contains__(self, key):
        return key in self.hot or self._spilled(key) is not _MISSING

    def __setitem__(self, key, value):
        self.hot[key] = value

    def __delitem__(self, key):
        del self.hot[key]

    def pop(self, key, *default):
        return self.hot.pop(key, *default)

    def _spilled_keys(self):
        if self.spill.store is None:
            return iter(())
        return (k for k in self._keys() if k not in self.hot)

    def __iter__(self):
        yield from self._spilled_keys()
        yield from list(self.hot)

    def __len__(self):
        if self._count is not None and self.spill.store is not None:
            # A spilled order is never also hot, so the SQL count is exact.
            return len(self.hot) + self._count()
        return len(self.hot) + sum(1 for _ in self._spilled_keys())


class SpillSet(MutableSet):
    def __init__(self, spill, read):
        self.hot = set()
        self.spill = spill
        self._read = read

    def __contains__(self, item):
        return item in self.hot or (self.spill.store is not None and self._read(item))

    def __iter__(self):
        return iter(set(self.hot))

    def __len__(self):
        return len(self.hot)

    def add(self, item):
        self.hot.add(item)

    def discard(self, item):
        self.hot.discard(item)


def evidence_maps(spill):
    """Build spill-aware maps; each read resolves through acknowledged records."""

    def field(oid, name):
        record = spill.record(oid)
        if record is None:
            return _MISSING
        value = record.get(name, _MISSING)
        return _MISSING if value is None and name in ("venue_client",) else value

    def deal(did):
        oid = spill.order_for_deal(did)
        if oid is None:
            return _MISSING
        return spill.record(oid)["deals"].get(str(did), _MISSING)

    def deals_by_order(oid):
        record = spill.record(oid)
        return _MISSING if record is None else {int(k): v for k, v in record["deals"].items()}

    def filled(identity):
        oid, did = identity
        record = spill.record(oid)
        return _MISSING if record is None or did not in record["filled"] else None

    def terminal(oid):
        record = spill.record(oid)
        if record is None or record["terminal"] is None:
            return _MISSING
        from nautilus_trader import model as m

        return getattr(m.OrderStatus, record["terminal"])

    def deal_keys():
        return (int(did) for _, record in spill.spilled_records() for did in record["deals"])

    def filled_keys():
        return ((oid, did) for oid, record in spill.spilled_records() for did in record["filled"])

    def terminal_keys():
        return (oid for oid, record in spill.spilled_records() if record["terminal"] is not None)

    def venue_keys():
        return (oid for oid, record in spill.spilled_records() if record.get("venue_client") is not None)

    def accepted(cid):
        oid = spill.order_for_cid(cid)
        return oid is not None and bool(spill.record(oid).get("accepted"))

    return dict(
        orders=SpillMap(spill, lambda oid: field(oid, "order"), spill.spilled_orders, spill.count),
        deals=SpillMap(spill, deal, deal_keys, spill.deal_count),
        deals_by_order=SpillMap(spill, deals_by_order, spill.spilled_orders, spill.count),
        filled=SpillMap(spill, filled, filled_keys),
        terminal=SpillMap(spill, terminal, terminal_keys),
        venue_clients=SpillMap(spill, lambda oid: field(oid, "venue_client"), venue_keys),
        accepted=SpillSet(spill, accepted),
    )


class LocalOrders(MutableMapping):
    """Live Nautilus orders stay hot; spilled CIDs still count as admitted."""

    def __init__(self, spill):
        self.hot = {}
        self.spill = spill

    def __getitem__(self, cid):
        return self.hot[cid]

    def get(self, cid, default=None):
        return self.hot.get(cid, default)

    def __contains__(self, cid):
        return cid in self.hot or self.spill.order_for_cid(cid) is not None

    def __setitem__(self, cid, order):
        self.hot[cid] = order

    def __delitem__(self, cid):
        del self.hot[cid]

    def pop(self, cid, *default):
        return self.hot.pop(cid, *default)

    def __iter__(self):
        return iter(list(self.hot))

    def __len__(self):
        return len(self.hot)
