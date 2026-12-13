"""Standard Nautilus execution reports over an authenticated MT5 read-only lease."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import re

from nautilus_trader import model as m
from nautilus_trader.core import UUID4
from nautilus_trader.live.clients import ExecutionClient

from tl_store.observation_metadata import ObservationMetadata

from ._account_observations import AccountObservations, read_history_mode
from .gateway import GatewayProfile, MT5Gateway, MT5GatewayError, private_endpoint
from .market_data import MT5Contract
from .reconciliation import ORDER_STATES, POSITION_SIDES, SIDES


_ORDER_TYPES = [
    m.OrderType.MARKET, m.OrderType.MARKET, m.OrderType.LIMIT, m.OrderType.LIMIT,
    m.OrderType.STOP_MARKET, m.OrderType.STOP_MARKET,
    m.OrderType.STOP_LIMIT, m.OrderType.STOP_LIMIT, m.OrderType.MARKET,
]
_ENTRIES = ("in", "out", "inout", "out_by")


@dataclass(frozen=True)
class MT5ReadOnlyExecutionConfig:
    profile: GatewayProfile
    token: str = field(repr=False)
    currency: str
    asset_class: m.AssetClass
    history_mode_path: Path | None = None
    timeout: float = 3

    def __post_init__(self):
        private_endpoint(self.profile)
        if not self.profile.demo or len(self.profile.symbols) != 1:
            raise ValueError("Require the qualified MT5 demo account and one symbol")
        if not isinstance(self.currency, str) or not re.fullmatch("[A-Z]{3}", self.currency):
            raise ValueError("Require the registered MT5 account currency")
        if self.history_mode_path is not None and (
            not isinstance(self.history_mode_path, Path) or not self.history_mode_path.is_absolute()
            or ".." in self.history_mode_path.parts
        ):
            raise ValueError("Require a protected absolute history-mode path")
        if not 0 < self.timeout <= 10:
            raise ValueError("Require the MT5 read-only request budget")
        MT5Gateway(self.profile, self.token, readonly=True, timeout=self.timeout)


def _ns(milliseconds):
    return milliseconds * 1_000_000 if milliseconds is not None else 0


def _time_ns(value):
    if type(value) is int and 0 <= value < 2**64:
        return value
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("Report bounds must be timezone aware")
    difference = value.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return ((difference.days * 86400 + difference.seconds) * 1_000_000 + difference.microseconds) * 1000


def _matches(report, command):
    instrument = getattr(command, "instrument_id", None)
    return instrument is None or report.instrument_id == instrument


class MT5ReadOnlyExecutionClient(ExecutionClient):
    def __init__(self, *, options, **kwargs):
        super().__init__(**kwargs)
        mode_path = options.history_mode_path
        self._observations = AccountObservations(
            options, history_mode=(lambda: read_history_mode(mode_path)) if mode_path else (lambda: "off"),
        )
        self._options = options
        self._lock = asyncio.Lock()
        self._active = False
        self._sample = None

    async def _connect(self):
        # The bounded first account query opens and authenticates the actual read-only lease.
        self._active = True

    async def _disconnect(self):
        async with self._lock:
            self._active = False
            self._sample = None

    async def _deny_order_mutation(self, command):
        raise PermissionError("Order mutations are forbidden on a read-only execution client")

    _submit_order = _deny_order_mutation
    _submit_order_list = _deny_order_mutation
    _modify_order = _deny_order_mutation
    _batch_modify_orders = _deny_order_mutation
    _cancel_order = _deny_order_mutation
    _batch_cancel_orders = _deny_order_mutation
    _cancel_all_orders = _deny_order_mutation

    def _metadata(self, kind, reference, event_ns, received_ns, fields, missing=None):
        return ObservationMetadata(
            kind, (str(self.account_id), *reference), event_ns, received_ns,
            fields, missing or {},
        ).to_dict()

    @staticmethod
    def _quantity(contract, lots):
        units = Decimal(lots) * contract.contract_size
        text = format(units, f".{contract.instrument.size_precision}f")
        if Decimal(text) != units:
            raise ValueError("MT5 observation exceeds instrument size precision")
        return m.Quantity.from_str(text)

    @staticmethod
    def _price(contract, value):
        value = Decimal(value)
        if value <= 0:
            return None
        text = format(value, f".{contract.instrument.price_precision}f")
        if Decimal(text) != value:
            raise ValueError("MT5 observation exceeds instrument price precision")
        return m.Price.from_str(text)

    def _position(self, row, contract, received_ns):
        report = m.PositionStatusReport(
            self.account_id, contract.instrument.id, POSITION_SIDES[row["type"]],
            self._quantity(contract, row["volume"]), _ns(row["time_update_msc"]), received_ns,
            venue_position_id=m.PositionId(row["identifier"]), avg_px_open=Decimal(row["price_open"]),
        )
        fields = dict(price_current=row["price_current"], unrealized_pnl=row["profit"],
                      stop_loss=row["sl"], take_profit=row["tp"])
        if row["contract_size"]:
            fields["contract_size"] = row["contract_size"]
        # A report carries the last update, and may not have an opening fill in the bounded history.
        fields["opened_utc_ns"] = _ns(row["time_msc"]) or None
        missing = {"opened_utc_ns": "not provided by the source"} if not fields["opened_utc_ns"] else {}
        metadata = self._metadata("position", (row["identifier"],), report.ts_last, received_ns, fields, missing)
        return report, metadata

    def _order(self, row, contract, received_ns):
        order_type = row["type"]
        side = None if order_type == 8 else SIDES[order_type % 2]
        initial, remaining = Decimal(row["volume_initial"]), Decimal(row["volume_current"])
        if initial <= 0 or not 0 <= remaining <= initial:
            raise ValueError("Invalid observed MT5 order quantities")
        report = m.OrderStatusReport(
            self.account_id, contract.instrument.id, m.VenueOrderId(row["ticket"]),
            side, _ORDER_TYPES[order_type], m.TimeInForce.GTC, ORDER_STATES[row["state"]],
            self._quantity(contract, initial), self._quantity(contract, initial - remaining),
            _ns(row["time_setup_msc"]), _ns(row["time_done_msc"] or row["time_setup_msc"]), received_ns,
            venue_position_id=m.PositionId(row["position_id"]) if row["position_id"] else None,
            price=self._price(contract, row["price_open"]),
        )
        fields = dict(volume_remaining=remaining)
        if order_type == 8:
            fields["order_type"] = "close_by"
        for key, value in (("stop_loss", row["sl"]), ("take_profit", row["tp"])):
            if Decimal(value):
                fields[key] = value
        return report, self._metadata("order", (row["ticket"],), report.ts_last, received_ns, fields)

    def _fill(self, row, contract, received_ns):
        commission = -(Decimal(row["commission"]) + Decimal(row["fee"]))
        report = m.FillReport(
            self.account_id, contract.instrument.id, m.VenueOrderId(row["order"]), m.TradeId(row["ticket"]),
            SIDES[row["type"]], self._quantity(contract, row["volume"]), self._price(contract, row["price"]),
            m.Money.from_decimal(commission, self.base_currency), m.LiquiditySide.NO_LIQUIDITY_SIDE,
            _ns(row["time_msc"]), received_ns,
            venue_position_id=m.PositionId(row["position_id"]) if row["position_id"] else None,
        )
        fields = dict(fee=row["fee"], commission=row["commission"], swap=row["swap"], entry=_ENTRIES[row["entry"]],
                      realized_pnl=row["profit"])
        if row["contract_size"] is not None:
            fields["contract_size"] = row["contract_size"]
        return report, self._metadata("fill", (row["ticket"],), report.ts_event, received_ns, fields)

    async def _refresh(self):
        if not self._active:
            raise MT5GatewayError("DISCONNECTED", "MT5 read-only execution client is not connected")
        observation = await self._observations.snapshot()
        received = observation["observation"]["observed_utc_ns"]
        contract = MT5Contract.from_symbol(observation["contract"], self._options.asset_class, received)
        wallet = observation["account"]
        fields = dict(
            balance=wallet["balance"], equity=wallet["equity"], margin_used=wallet["margin"],
            margin_free=wallet["margin_free"], unrealized_pnl=wallet["profit"], leverage=None,
            positions_complete=True, funds_complete=True, orders_complete=observation["orders"] is not None,
            order_history_complete=observation["history"] is not None, deals_complete=observation["deals"] is not None,
            more_orders=observation["more"]["orders"], more_order_history=observation["more"]["history"],
            more_deals=observation["more"]["executions"],
        )
        for source, target in (("orders", "orders"), ("history", "order_history"), ("executions", "deals")):
            if source in observation["errors"]:
                fields[f"{target}_unavailable"] = observation["errors"][source]
        coverage = observation["coverage"]
        if coverage is not None:
            fields.update(coverage_from_utc_ns=_ns(coverage["from_ms"]), coverage_to_utc_ns=_ns(coverage["to_ms"]))
        supplemental = [self._metadata("account", (), received, received, fields, {"leverage": "not provided by the source"})]
        reports = {}
        for section, converter in (
            ("positions", self._position), ("orders", self._order),
            ("history", self._order), ("deals", self._fill),
        ):
            reports[section] = []
            for row in observation[section] or ():
                report, metadata = converter(row, contract, received)
                reports[section].append(report)
                supplemental.append(metadata)

        currency = self.base_currency
        step = Decimal(1).scaleb(-currency.precision)
        total, locked = wallet["equity"].quantize(step), wallet["margin"].quantize(step)
        balance = m.AccountBalance(m.Money.from_decimal(total, currency), m.Money.from_decimal(locked, currency),
                                   m.Money.from_decimal(total - locked, currency))
        state = m.AccountState(
            self.account_id, self.account_type, [balance], [], True, UUID4(), received, received,
            base_currency=currency, info={"observation_metadata": supplemental},
        )
        self._handle_event(state)
        self._sample = reports

    async def _query_account(self, command):
        async with self._lock:
            await self._refresh()

    async def _snapshot_reports(self):
        async with self._lock:
            if self._sample is None:
                await self._refresh()
            return self._sample

    @staticmethod
    def _within(command, timestamp):
        return ((command.start is None or timestamp >= _time_ns(command.start))
                and (command.end is None or timestamp <= _time_ns(command.end)))

    async def _generate_order_status_reports(self, command):
        reports = await self._snapshot_reports()
        orders = reports["orders"] if command.open_only else [*reports["orders"], *reports["history"]]
        return [row for row in orders if _matches(row, command) and self._within(command, row.ts_last)]

    async def _generate_order_status_report(self, command):
        if command.venue_order_id is None:
            return None
        reports = await self._snapshot_reports()
        return next((row for row in (*reports["orders"], *reports["history"])
                     if _matches(row, command) and row.venue_order_id == command.venue_order_id), None)

    async def _generate_position_status_reports(self, command):
        reports = await self._snapshot_reports()
        return [row for row in reports["positions"] if _matches(row, command)]

    async def _generate_fill_reports(self, command):
        reports = await self._snapshot_reports()
        return [row for row in reports["deals"] if _matches(row, command) and self._within(command, row.ts_event)
                and (command.venue_order_id is None or row.venue_order_id == command.venue_order_id)]

    async def _query_order(self, command):
        report = await self._generate_order_status_report(command)
        if report is not None:
            self._handle_report(report)
