"""The MT5 execution transport keeps order evidence only in its SQLite journal."""
import asyncio
import gc
import tracemalloc
from decimal import Decimal

from test_execution import DEAL, ORDER, run_case
from tl_store.mt5.execution import MT5MarketExecution


def exact_broker(counter):
    """Answer each targeted query for the order that was just sent."""
    def reply(op, params, data):
        if op == "send":
            counter["n"] += 1
            counter["comment"] = params["request"]["comment"]
            n = counter["n"]
            return dict(retcode=10009, order=10_000 + n, deal=20_000 + n)
        n = counter["n"]
        if op == "history_orders" and "ticket" in params:
            return [dict(ORDER, ticket=10_000 + n, comment=counter["comment"], position_id=30_000 + n)]
        if op == "deals" and "order" in params:
            return [dict(DEAL, ticket=20_000 + n, order=10_000 + n, position_id=30_000 + n)]
        return data
    return reply


def test_transport_retention_does_not_grow_with_settled_orders(tmp_path):
    counter = dict(n=0, comment=None)
    result = {}

    async def scenario(config, calls):
        async with MT5MarketExecution(config) as execution:
            async def submit(n):
                outcome = await execution.submit("BTCUSD", "BUY", Decimal("0.02"), "IOC", f"C{n:05d}")
                assert outcome.status == "FILLED"
                calls.clear()  # the fixture records every request; keep it out of the measurement

            for n in range(40):  # warm caches
                await submit(n)
            gc.collect()
            tracemalloc.start()
            try:
                for n in range(40, 100):
                    await submit(n)
                gc.collect()
                low = tracemalloc.get_traced_memory()[0]
                for n in range(100, 340):
                    await submit(n)
                gc.collect()
                high = tracemalloc.get_traced_memory()[0]
            finally:
                tracemalloc.stop()
            result["kib_per_order"] = (high - low) / 240 / 1024
            # Everything per order is in the journal, not in process containers.
            for name in ("_position_times", "_contracts"):
                assert len(getattr(execution, name)) <= 1
            rows = execution._db.execute("SELECT COUNT(*) FROM confirmed_order_bindings").fetchone()[0]
            assert rows == 340

    run_case(tmp_path, scenario, broker=exact_broker(counter))
    print("MT5_KIB_PER_ORDER", round(result["kib_per_order"], 3))
    assert result["kib_per_order"] < 0.25, result
