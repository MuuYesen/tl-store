"""Bounded authoritative MT5 reconciliation using official Nautilus reports."""

from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal

from nautilus_trader import model as m

from .execution import positive_id, timestamp
from .gateway import MT5GatewayError
from .market_data import number


SIDES = {0: m.OrderSide.BUY, 1: m.OrderSide.SELL}
POSITION_SIDES = {0: m.PositionSide.LONG, 1: m.PositionSide.SHORT}
ORDER_STATES = {
    0: m.OrderStatus.SUBMITTED, 1: m.OrderStatus.ACCEPTED, 2: m.OrderStatus.CANCELED,
    3: m.OrderStatus.PARTIALLY_FILLED, 4: m.OrderStatus.FILLED, 5: m.OrderStatus.REJECTED,
    6: m.OrderStatus.EXPIRED, 7: m.OrderStatus.SUBMITTED, 8: m.OrderStatus.PENDING_UPDATE,
    9: m.OrderStatus.PENDING_CANCEL,
}
ORDER_TIME_POLICIES = {0: m.TimeInForce.GTC, 1: m.TimeInForce.DAY, 2: m.TimeInForce.GTD, 3: m.TimeInForce.GTD}
MARKET_FILL_POLICIES = {0: m.TimeInForce.FOK, 1: m.TimeInForce.IOC, 2: m.TimeInForce.GTC}
MAX_RECORDS = 4096
MAX_TARGETS = 128


@dataclass(frozen=True)
class MT5ReconciliationSnapshot:
    orders: tuple
    fills: tuple
    positions: tuple


class MT5Reconciler:
    def __init__(self, request, contracts, account_id, currency, to_utc, client_id, clock_ns):
        self.request = request
        self.contracts = contracts
        self.account_id = account_id
        self.currency = currency
        self.to_utc = to_utc
        self.client_id = client_id
        self.clock_ns = clock_ns

    async def _rows(self, op, params):
        entries = await self.request(op, params)
        if (not isinstance(entries, list) or len(entries) > MAX_RECORDS
                or any(not isinstance(row, dict) or not isinstance(row.get("symbol"), str) for row in entries)):
            raise ValueError("MT5 returned invalid or excessive reconciliation rows")
        return [row for row in entries if row["symbol"] in self.contracts]

    @staticmethod
    def _merge(current, rows):
        for row in rows:
            ticket = positive_id(row["ticket"])
            known = current.get(ticket)
            if known is not None and known != row:
                raise ValueError("Conflicting MT5 facts for the same ticket")
            current[ticket] = row
        if len(current) > MAX_RECORDS:
            raise ValueError("MT5 reconciliation exceeds the record limit")

    @staticmethod
    def _venue_id(value):
        return m.PositionId(str(positive_id(value))) if value != 0 else None

    @staticmethod
    def _units(contract, lots):
        units = lots * contract.contract_size
        if lots < 0 or lots % contract.step:
            raise ValueError("MT5 quantity violates the venue lot contract")
        return m.Quantity.from_str(format(units, f".{contract.instrument.size_precision}f"))

    def _source_time(self, kind, row, field):
        return self.to_utc(timestamp(row[field]), kind, positive_id(row["ticket"]), field)

    def _order(self, row, now):
        spec = self.contracts[row["symbol"]]
        kind = row["type"]
        if type(kind) is not int or not 0 <= kind <= 5:
            raise ValueError("Unsupported MT5 order type during reconciliation")
        side = SIDES[kind % 2]
        instrument = spec.instrument
        price, trigger = None, None
        if kind <= 1:
            order_type = m.OrderType.MARKET
            tif = MARKET_FILL_POLICIES[row["type_filling"]]
        else:
            px = number(row["price_open"])
            if px <= 0 or px % number(str(instrument.price_increment)):
                raise ValueError("MT5 pending order price violates the tick size")
            value = m.Price.from_str(format(px, f".{instrument.price_precision}f"))
            if kind <= 3:
                order_type, price = m.OrderType.LIMIT, value
            else:
                order_type, trigger = m.OrderType.STOP_MARKET, value
            tif = ORDER_TIME_POLICIES[row["type_time"]]
        first, remaining = number(row["volume_initial"]), number(row["volume_current"])
        status = ORDER_STATES[row["state"]]
        if (not 0 <= remaining <= first or first <= 0
                or (status == m.OrderStatus.FILLED and remaining != 0)
                or (status == m.OrderStatus.REJECTED and remaining != first)
                or (status == m.OrderStatus.PARTIALLY_FILLED and not 0 < remaining < first)):
            raise ValueError("MT5 order state and quantities disagree")
        accepted = self._source_time("order", row, "time_setup_msc")
        last = self._source_time("order", row, "time_done_msc") if row["time_done_msc"] else accepted
        if last < accepted:
            raise ValueError("MT5 order timestamps disagree")
        position = self._venue_id(row["position_id"])
        return m.OrderStatusReport(
            self.account_id, instrument.id, m.VenueOrderId(str(positive_id(row["ticket"]))),
            side, order_type, tif, status, self._units(spec, first),
            self._units(spec, first - remaining), accepted, last, now,
            client_order_id=self.client_id(row), venue_position_id=position, price=price, trigger_price=trigger,
        )

    def _fill(self, row, order, now):
        contract = self.contracts[row["symbol"]]
        instrument = contract.instrument
        side, position = SIDES[row["type"]], self._venue_id(row["position_id"])
        if (order.instrument_id != instrument.id or order.order_side != side or position is None
                or order.venue_position_id != position):
            raise ValueError("MT5 deal and order identity differ")
        units = self._units(contract, number(row["volume"]))
        price = number(row["price"])
        if units.as_decimal() <= 0 or price <= 0 or price % number(str(instrument.price_increment)):
            raise ValueError("MT5 deal violates contract increments")
        fee = -(number(row["commission"]) + number(row["fee"]))
        source = self._source_time("deal", row, "time_msc")
        if source < order.ts_accepted:
            raise ValueError("MT5 deal predates its order")
        return m.FillReport(
            self.account_id, instrument.id, order.venue_order_id, m.TradeId(str(positive_id(row["ticket"]))),
            side, units, m.Price.from_str(format(price, f".{instrument.price_precision}f")),
            m.Money.from_decimal(fee, self.currency), m.LiquiditySide.NO_LIQUIDITY_SIDE, source, now,
            client_order_id=order.client_order_id, venue_position_id=position,
        )

    def _position(self, row, now):
        contract = self.contracts[row["symbol"]]
        position_id = m.PositionId(str(positive_id(row["identifier"])))
        price = number(row["price_open"])
        units = self._units(contract, number(row["volume"]))
        if price <= 0 or units.as_decimal() <= 0:
            raise ValueError("Invalid MT5 open position snapshot")
        return m.PositionStatusReport(
            self.account_id, contract.instrument.id, POSITION_SIDES[row["type"]], units,
            self._source_time("position", row, "time_update_msc"), now, venue_position_id=position_id, avg_px_open=price,
        )

    def _positions(self, rows, now):
        reports = {}
        for row in rows:
            pos = self._position(row, now)
            if pos.venue_position_id in reports:
                raise ValueError("Duplicate MT5 stable position identifier")
            reports[pos.venue_position_id] = pos
        return reports

    @staticmethod
    def _position_inventory(reports):
        return {str(k): (v.instrument_id, v.position_side, v.quantity, v.ts_last, v.avg_px_open)
                for k, v in reports.items()}

    @staticmethod
    def _position_reality(fills, positions, raw_fills):
        amounts = defaultdict(Decimal)
        for fill in fills:
            raw = raw_fills[int(str(fill.trade_id))]
            sign = int(fill.order_side == m.OrderSide.BUY) * 2 - 1
            key = (fill.instrument_id, fill.venue_position_id)
            volume = fill.last_qty.as_decimal() * sign
            prior = amounts[key]
            if (type(raw.get("entry")) is not int or raw["entry"] not in {0, 1}
                    or (raw["entry"] == 0 and prior * volume < 0)
                    or (raw["entry"] == 1 and (prior * volume >= 0 or abs(volume) > abs(prior)))):
                raise ValueError("MT5 hedge position has incomplete or inconsistent lifecycle fills")
            amounts[key] += volume
        actual = {(v.instrument_id, v.venue_position_id):
                  v.quantity.as_decimal() * (1 if v.position_side == m.PositionSide.LONG else -1)
                  for v in positions.values()}
        if {key: value for key, value in amounts.items() if value} != actual:
            raise ValueError("MT5 history and current hedge inventory disagree")

    def units_of(self, symbol, lots):
        """Contract units of ``lots`` of ``symbol`` (the same conversion the fill reports use)."""
        return self._units(self.contracts[symbol], number(lots)).as_decimal()

    async def open_positions(self):
        """The open positions at this instant only (no deal history): what the daily settlement samples."""
        return tuple(self._positions(await self._rows("positions", {}), self.clock_ns()).values())

    async def snapshot(self, params):
        try:
            return await self._snapshot(params)
        except (KeyError, TypeError, ValueError, ArithmeticError) as error:
            raise MT5GatewayError("RECONCILIATION_UNVERIFIED", "MT5 order, deal and position facts do not reconcile") from error

    async def _snapshot(self, params):
        now = self.clock_ns()
        initial = self._positions(await self._rows("positions", {}), now)
        starting_orders = {}
        self._merge(starting_orders, await self._rows("orders", {}))
        orders, deals = dict(starting_orders), {}
        self._merge(orders, await self._rows("history_orders", params))
        self._merge(deals, [r for r in await self._rows("deals", params) if r["type"] in SIDES])
        targets = {int(str(key)) for key in initial}
        targets.update(positive_id(row["position_id"]) for row in deals.values())
        targets.update(positive_id(row["position_id"]) for row in orders.values() if row["position_id"])
        if len(targets) > MAX_TARGETS:
            raise ValueError("MT5 reconciliation exceeds the position limit")
        for position in sorted(targets):
            scope = {"position": position}
            linked_orders = await self._rows("history_orders", scope)
            linked_deals = [r for r in await self._rows("deals", scope) if r["type"] in SIDES]
            for rows, current in ((linked_orders, orders), (linked_deals, deals)):
                if any(row["position_id"] != position for row in rows):
                    raise ValueError("MT5 targeted lifecycle returned a foreign position")
                linked = {row["ticket"] for row in rows}
                if any(row["position_id"] == position and ticket not in linked for ticket, row in current.items()):
                    # An order may still reside in the live orders table.
                    if current is deals or any(row["time_done_msc"] for ticket, row in current.items()
                                               if row["position_id"] == position and ticket not in linked):
                        raise ValueError("MT5 targeted lifecycle omitted an already-observed broker record")
                self._merge(current, rows)

        await self._complete_order_deals(orders, deals)
        projected_orders = {ticket: self._order(row, now) for ticket, row in orders.items()}
        fills, filled_by_ticket = [], defaultdict(Decimal)
        for row in deals.values():
            order = projected_orders[positive_id(row["order"])]
            report = self._fill(row, order, now)
            fills.append(report)
            filled_by_ticket[order.venue_order_id] += report.last_qty.as_decimal()
        for order in projected_orders.values():
            if filled_by_ticket[order.venue_order_id] != order.filled_qty.as_decimal():
                raise ValueError("MT5 order filled quantity and deal sum disagree")
        fills.sort(key=lambda fill: (fill.ts_event, int(str(fill.trade_id))))
        current = self._positions(await self._rows("positions", {}), now)
        ending_orders = {}
        self._merge(ending_orders, await self._rows("orders", {}))
        if self._order_inventory(starting_orders) != self._order_inventory(ending_orders):
            raise ValueError("MT5 active orders changed during reconciliation")
        if self._position_inventory(initial) != self._position_inventory(current):
            raise ValueError("MT5 position snapshot changed during reconciliation")
        self._position_reality(fills, current, deals)
        return MT5ReconciliationSnapshot(
            tuple(sorted(projected_orders.values(), key=lambda order: (order.ts_accepted, int(str(order.venue_order_id))))),
            tuple(fills), tuple(current.values()),
        )


    async def _complete_order_deals(self, orders, deals):
        lots_by_order = defaultdict(Decimal)
        for deal in deals.values():
            lots_by_order[positive_id(deal["order"])] += number(deal["volume"])
        incomplete = [ticket for ticket, row in orders.items()
                      if number(row["volume_initial"]) - number(row["volume_current"]) != lots_by_order[ticket]]
        if len(incomplete) > MAX_TARGETS:
            raise ValueError("MT5 reconciliation exceeds the order-ticket limit")
        for ticket in incomplete:
            rows = [r for r in await self._rows("deals", {"order": ticket}) if r["type"] in SIDES]
            if any(row["order"] != ticket for row in rows):
                raise ValueError("MT5 targeted deal history returned a foreign order")
            targeted = {row["ticket"] for row in rows}
            if any(previous["order"] == ticket and key not in targeted for key, previous in deals.items()):
                raise ValueError("MT5 targeted deal history omitted an observed deal")
            self._merge(deals, rows)

    @staticmethod
    def _order_inventory(rows):
        fields = ("symbol", "type", "type_filling", "type_time", "state", "volume_initial", "volume_current",
                  "price_open", "time_setup_msc", "time_done_msc", "position_id", "magic", "comment", "sl", "tp")
        return {ticket: tuple(row.get(name) for name in fields) for ticket, row in rows.items()}
