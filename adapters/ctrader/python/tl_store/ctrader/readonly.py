"""Nautilus execution queries backed by a native non-trading cTrader lease."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from nautilus_trader import model as m
from nautilus_trader.core import UUID4
from nautilus_trader.live.clients import ExecutionClient
from tl_store.observation_metadata import ObservationMetadata

from .errors import _cleanup_after_failure
from .execution import project_funds
from .provider import integer, load_contracts
from .reports import EvidencePending, decode, fill_report, observation_order_report, position_report

_MS = 1_000_000
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MAX_HISTORY_MS = 7 * 24 * 60 * 60 * 1000


def _milliseconds(value):
    if value.tzinfo is None:
        raise ValueError("Explicit UTC history clock required")
    return (value - _EPOCH) // timedelta(milliseconds=1)


def _money(row, key, digits):
    if key not in row or row[key] is None or digits is None:
        return None
    digits = integer(digits)
    if not 0 <= digits <= 28:
        raise ValueError("Unsupported cTrader money precision")
    return Decimal(integer(row[key])).scaleb(-digits)


def _metadata(kind, reference, ts_event, ts_init, fields, reasons):
    return ObservationMetadata(
        kind, reference, ts_event, ts_init, fields,
        {key: reasons[key] for key, value in fields.items() if value is None},
    )


class CTraderReadOnlyExecutionClient(ExecutionClient):
    """Reports are observations only. No order admission, reconciliation or recovery worker."""

    def __init__(self, *, options, session, **kwargs):
        if not options.read_only or not session.options.read_only:
            raise ValueError("Read-only client requires a read-only account session")
        super().__init__(**kwargs)
        self.options = options
        self.session = session
        self.transport = self._reader = self._account = self._current = None
        self.contracts = {}
        self._lock = asyncio.Lock()
        self._account_cache = None

    async def _connect(self):
        try:
            self.transport = await self.session.acquire(execution=False)
            self._reader = self.create_task(self._drain(), "ctrader-observation-reader")
            await self._query_account(None)
        except BaseException as error:
            await _cleanup_after_failure(self, error, self._disconnect)
            raise

    async def _disconnect(self):
        try:
            if self._reader is not None:
                self._reader.cancel()
                await asyncio.gather(self._reader, return_exceptions=True)
            if self.transport is not None:
                await self.transport.close()
        finally:
            self._reader = self.transport = self._current = None
            self._account = None
            self._account_cache = None
            self.contracts.clear()

    async def _drain(self):
        try:
            while True:
                await self.transport.next_event()
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            await _cleanup_after_failure(self, error, self.transport.halt, lambda: self.session.fail(error))
            raise

    async def _deny_write(self, command):
        raise PermissionError("The cTrader observation client cannot mutate broker orders")

    _submit_order = _submit_order_list = _modify_order = _deny_write
    _cancel_order = _cancel_all_orders = _batch_cancel_orders = _batch_modify_orders = _deny_write

    async def _generate_mass_status(self, lookback_mins):
        # The Collector explicitly queries report types. Do not start the live
        # execution engine's default fallback reconciliation against this client.
        return None

    async def _require_lease(self):
        if self.transport is None:
            raise ConnectionError("The cTrader observation client is disconnected")
        if self._reader.done():
            self._reader.result()
            raise ConnectionError("The cTrader observation reader ended")
        await self.transport.check_epoch(self.transport.epoch)

    def _check_account(self, ctid, login, deposit, currency):
        ctid, login, deposit = (integer(value) for value in (ctid, login, deposit))
        if ctid != self.transport.account_id or login != self.options.expected_login or deposit <= 0:
            raise ValueError("Broker evidence belongs to another cTrader account")
        evidence = self.options.economics
        if evidence is not None and (
            (ctid, login, deposit, currency) != (
                evidence.ctid_trader_account_id, evidence.trader_login,
                evidence.deposit_asset_id, evidence.commission_currency,
            )
        ):
            raise ValueError("cTrader commission evidence does not match the authenticated account")
        identity = (ctid, login, deposit, currency)
        if self._account is not None and self._account != identity:
            raise ValueError("Broker account identity changed in one observation lease")
        self._account = identity

    async def _load_symbols(self, decoded):
        missing = {row["symbol_id"] for row in decoded} - self.contracts.keys()
        if not missing:
            return
        if len(self.contracts) + len(missing) > 1000:
            raise ValueError("Observation instrument budget exceeded")
        specs = await load_contracts(self.transport, self.options, self.clock.timestamp_ns(), symbol_ids=missing)
        self.contracts.update(specs)
        for spec in specs.values():
            self._handle_instrument(spec.instrument)

    def _cache_account_supplement(self, supplement, *, balances, observed, init):
        if supplement.kind != "account" or supplement.reference != (str(self.account_id),):
            return
        self._account_cache = {
            "observed": observed,
            "init": init,
            "balances": list(balances),
            "fields": dict(supplement.fields),
            "missing": dict(supplement.missing),
        }

    def _refresh_account_coverage(self, *, start, end, **updates):
        cache = self._account_cache
        if cache is None:
            init = self.clock.timestamp_ns()
            fields = dict(updates)
            fields["coverage_from_utc_ns"] = start * _MS
            fields["coverage_to_utc_ns"] = end * _MS
            supplement = _metadata("account", (str(self.account_id),), init, init, fields, {})
            self._publish([supplement], init=init)
            return
        fields = dict(cache["fields"])
        missing = dict(cache["missing"])
        fields.update(updates)
        fields["coverage_from_utc_ns"] = start * _MS
        fields["coverage_to_utc_ns"] = end * _MS
        if fields.get("order_history_complete") is True:
            fields.pop("order_history_unavailable", None)
        if fields.get("deals_complete") is True:
            fields.pop("deals_unavailable", None)
        reasons = {key: missing[key] for key, value in fields.items() if value is None and key in missing}
        supplement = _metadata(
            "account", (str(self.account_id),), cache["observed"], cache["init"], fields, reasons,
        )
        self._cache_account_supplement(
            supplement, balances=cache["balances"], observed=cache["observed"], init=cache["init"],
        )
        self._publish(
            [supplement], balances=cache["balances"], observed=cache["observed"], init=cache["init"],
        )

    def _publish(self, supplements, *, balances=(), observed=None, init=None):
        if not supplements:
            return
        now = self.clock.timestamp_ns() if init is None else init
        event_observed = now if observed is None else observed
        for supplement in supplements:
            self._cache_account_supplement(
                supplement, balances=balances, observed=event_observed, init=now,
            )
        self._handle_event(m.AccountState(
            self.account_id, self.account_type, list(balances), [], True, UUID4(),
            event_observed, now, base_currency=m.Currency.from_str(self._account[3]),
            info={"observation_metadata": [value.to_dict() for value in supplements]},
        ))

    async def _snapshot(self):
        """Use the same Rust Funds checks as trading, on a lease without an execution carrier."""
        await self._require_lease()
        try:
            observation = await self.transport.funds()
        except RuntimeError:
            await self._require_lease()
            observation = None

        if observation is None:
            # A balance and inventories can still qualify independently of derived funds.
            sample = await self.transport.observe()
            clocks = sample["observation"]
            if not sample["complete"]["positions"] or not sample["complete"]["orders"]:
                raise RuntimeError("Inventory changed during cTrader observation")
            await self.transport.check_epoch(integer(clocks["epoch"]), integer(clocks["revision_after"]))
            account, raw = sample["account"], sample["raw"]
            self._check_account(account["ctid_trader_account_id"], account["trader_login"],
                                account["deposit_asset_id"], account["currency"])
            wire_trader = raw["trader"]["trader"]
            state = await self.transport.state()
            if integer(state["epoch"]) != integer(clocks["epoch"]) or integer(state["revision"]) != integer(clocks["revision_after"]):
                raise RuntimeError("Inventory revision changed before cTrader observation clock")
            observed = integer(state["utc_ns"])
            wallet = dict(balance=_money(wire_trader, "balance", wire_trader["moneyDigits"]),
                          equity=None, margin_used=None, margin_free=None, unrealized_pnl=None)
            balances, pnl, inventory = [], {}, raw["reconcile"]
            if inventory.get("hasMore", False) is not False:
                raise RuntimeError("Incomplete cTrader observation inventory")
        else:
            funds, raw = observation["funds"], observation["raw"]
            account = funds["account"]
            self._check_account(account["ctid_trader_account_id"], account["trader_login"],
                                account["deposit_asset_id"], funds["currency"])
            wire_trader = raw["trader_after"]["trader"]
            observed = integer(funds["observed_utc_ns"])
            balance, _ = project_funds(funds)
            balances, inventory = [balance], raw["reconcile_after"]
            raw_wallet = funds["raw"]
            wallet = dict(balance=raw_wallet["balance"], equity=raw_wallet["equity"],
                          margin_used=raw_wallet["used_margin"], margin_free=raw_wallet["free_margin"],
                          unrealized_pnl=raw_wallet["net_unrealized_pnl"])
            pnl_wire = raw["pnl"]
            pnl = {
                integer(row["positionId"]): _money(row, "netUnrealizedPnL", pnl_wire.get("moneyDigits"))
                for row in pnl_wire.get("positionUnrealizedPnL", [])
            }
        wallet["leverage"] = _money(wire_trader, "leverageInCents", 2)
        if wallet["leverage"] is not None and wallet["leverage"] <= 0:
            wallet["leverage"] = None
        return observed, balances, wallet, inventory, pnl

    async def _query_account(self, command):
        if command is not None and command.account_id != self.account_id:
            raise PermissionError("Account query differs from the cTrader observation account")
        async with self._lock:
            observed, balances, wallet, inventory, pnl = await self._snapshot()
            positions, orders = inventory.get("position", []), inventory.get("order", [])
            if max(len(positions), len(orders)) > self.options.max_history_records:
                raise BufferError("cTrader current inventory exceeds configured bound")
            position_rows = [decode("position", wire) for wire in positions]
            order_rows = [decode("order", wire) for wire in orders]
            await self._load_symbols(position_rows + order_rows)
            init, reference = self.clock.timestamp_ns(), (str(self.account_id),)
            account_fields = dict(wallet, positions_complete=True, orders_complete=True,
                                  funds_complete=bool(balances), order_history_complete=False, deals_complete=False,
                                  scope="full" if balances else "wallet_positions",
                                  order_history_unavailable="Order history is queried separately",
                                  deals_unavailable="Fills are queried separately")
            reasons = {key: "Native funds observation unavailable" for key in wallet}
            reasons["leverage"] = "Account has no single configured leverage ratio"
            supplements = [_metadata("account", reference, observed, init, account_fields, reasons)]
            position_reports, order_reports = [], []
            for wire, row in zip(positions, position_rows, strict=True):
                spec = self.contracts[row["symbol_id"]]
                report = position_report(wire, spec, self.account_id, init)
                position_reports.append(report)
                opened = integer(row["open_timestamp_ms"]) * _MS
                fields = dict(price_current=None, unrealized_pnl=pnl.get(row["position_id"]),
                              opened_utc_ns=opened,
                              stop_loss=wire["stopLoss"] if wire.get("stopLoss") else None,
                              take_profit=wire["takeProfit"] if wire.get("takeProfit") else None)
                for key in ("stop_loss", "take_profit"):
                    if fields[key] is not None:
                        value = Decimal(str(fields[key]))
                        fields[key] = value if value > 0 else None
                reasons = dict(price_current="No synchronized source mark observed",
                               unrealized_pnl="Source position PnL unavailable",
                               stop_loss="Position has no source stop loss", take_profit="Position has no source take profit")
                supplements.append(_metadata("position", (*reference, str(report.venue_position_id)),
                                             report.ts_last, init, fields, reasons))
            for row in order_rows:
                order_reports.append(observation_order_report(row, self.contracts[row["symbol_id"]], self.account_id, init))
            self._current = position_reports, order_reports
            self._publish(supplements, balances=balances, observed=observed, init=init)

    async def _inventory(self, command, index):
        await self._require_lease()
        if self._current is None:
            await self._query_account(None)
        return [r for r in self._current[index] if command.instrument_id is None or command.instrument_id == r.instrument_id]

    async def _generate_position_status_reports(self, command):
        return await self._inventory(command, 0)

    async def _generate_order_status_report(self, command):
        if command.venue_order_id is None:
            return None
        async with self._lock:
            await self._require_lease()
            identity = integer(str(command.venue_order_id))
            response = await self.transport.request("order_details", {"orderId": identity})
            row = decode("order", response["order"])
            if row["order_id"] != identity or response.get("hasMore", False) is not False:
                raise ValueError("Incomplete or mismatched order details")
            await self._load_symbols([row])
            spec = self.contracts[row["symbol_id"]]
            if command.instrument_id is not None and command.instrument_id != spec.instrument.id:
                return None
            return observation_order_report(row, spec, self.account_id, self.clock.timestamp_ns())

    async def _query_order(self, command):
        report = await self._generate_order_status_report(command)
        if report is not None:
            self._handle_report(report)

    async def _history(self, command, operation, key, id_key, time_key):
        await self._require_lease()
        end = _milliseconds(command.end) if command.end is not None else self.clock.timestamp_ns() // _MS
        start = _milliseconds(command.start) if command.start is not None else max(0, end - self.options.history_lookback_ms)
        if not 0 <= start <= end <= 2_147_483_646_000 or end - start > _MAX_HISTORY_MS:
            raise ValueError("Bounded cTrader history range required")
        epoch = self.transport.epoch
        visits, bound = 0, self.options.max_history_records
        pending, unique = [(start, end)], {}
        while pending:
            low, high = pending.pop()
            visits += 1
            if visits > min(bound, 256):
                raise BufferError("cTrader history request budget exceeded")
            reply = await self.transport.request(operation, {"fromTimestamp": low, "toTimestamp": high})
            more = reply["hasMore"]
            if type(more) is not bool:
                raise ValueError("Missing cTrader history coverage")
            if more:
                if low == high:
                    raise BufferError("cTrader history truncates an indivisible millisecond")
                middle = (low + high) // 2
                pending.extend(((middle + 1, high), (low, middle)))
                continue
            rows = reply.get(key, [])
            if not isinstance(rows, list) or len(rows) > bound:
                raise BufferError("Invalid cTrader history page size")
            for wire in rows:
                row = decode(key, wire)
                if not low <= row[time_key] <= high:
                    raise ValueError("cTrader history event source clock falls outside its queried interval")
                identity = row[id_key]
                if unique.setdefault(identity, (row, wire)) != (row, wire):
                    raise ValueError("Conflicting cTrader history identity")
                if len(unique) > bound:
                    raise BufferError("cTrader history exceeds configured bounds")
        await self.transport.check_epoch(epoch)
        items = sorted(unique.values(), key=lambda item: (item[0][time_key], item[0][id_key]))
        await self._load_symbols([row for row, _ in items])
        filtered = [(row, wire) for row, wire in items if command.instrument_id is None
                    or command.instrument_id == self.contracts[row["symbol_id"]].instrument.id]
        return start, end, filtered

    async def _generate_order_status_reports(self, command):
        if command.open_only:
            return await self._inventory(command, 1)
        async with self._lock:
            start, end, items = await self._history(command, "orders", "order", "order_id", "update_timestamp_ms")
            init = self.clock.timestamp_ns()
            reports = [
                observation_order_report(row, self.contracts[row["symbol_id"]], self.account_id, init)
                for row, _ in items
            ]
            self._refresh_account_coverage(start=start, end=end, order_history_complete=True)
            return reports

    async def _generate_fill_reports(self, command):
        async with self._lock:
            start, end, items = await self._history(command, "deals", "deal", "deal_id", "execution_timestamp_ms")
            init = self.clock.timestamp_ns()
            reports = []
            omitted = False
            for row, wire in items:
                if row["deal_status"] not in (2, 3) or Decimal(row["filled_volume"]) <= 0:
                    continue
                if command.venue_order_id is not None and str(command.venue_order_id) != str(row["order_id"]):
                    continue
                try:
                    reports.append(fill_report(wire, self.contracts[row["symbol_id"]], self.account_id,
                                               self.options.economics, init))
                except EvidencePending:
                    omitted = True
            if omitted:
                self._refresh_account_coverage(
                    start=start, end=end, deals_complete=False,
                    deals_unavailable="Nautilus FillReport requires verified source commission",
                )
            else:
                self._refresh_account_coverage(start=start, end=end, deals_complete=True)
            return reports
