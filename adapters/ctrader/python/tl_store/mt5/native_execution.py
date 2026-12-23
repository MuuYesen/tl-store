"""Official NautilusTrader Python execution client for the MT5 demo market core."""

import asyncio
from datetime import datetime
from decimal import Decimal
import logging
import sys
import time

from nautilus_trader import model as m
from nautilus_trader.core import UUID4
from nautilus_trader.live.clients import ExecutionClient, ExecutionClientFactory

from ._read_only_execution import MT5ReadOnlyExecutionClient, MT5ReadOnlyExecutionConfig
from .broker_clock import MT5BrokerClock
from .execution import DuplicateMT5Intent, MT5ExecutionConfig, MT5PreSendError, MT5MarketExecution
from .gateway import MT5GatewayError
from .market_data import number
from .market_status import order_block_reason
from .reconciliation import MT5Reconciler


LOG = logging.getLogger(__name__)
SESSION_CACHE_SECONDS = 15


class MT5ExecutionClient(ExecutionClient):
    def __init__(self, *, name, options, qualification_only=False, on_stream_loss=None,
                 on_submit_response=None, **kwargs):
        super().__init__(name=name, **kwargs)
        self._native_client_id = m.ClientId(name)
        self.options = options
        self.qualification_only = qualification_only
        self.on_stream_loss = on_stream_loss
        self.on_submit_response = on_submit_response
        self.transport = None
        self._reconciler = None
        self._account_observation_task = None
        self._account_observation_needed = False
        self._sessions = {}  # symbol -> (monotonic expiry, gateway session report)

    async def _connect(self):
        if self.qualification_only:
            raise MT5GatewayError("QUALIFICATION_ONLY", "MT5 Store is limited to offline assembly")
        broker_clock = MT5BrokerClock()
        transport = MT5MarketExecution(self.options, broker_clock=broker_clock)
        if self.on_stream_loss is not None:
            transport.gateway.watch_stream_loss(self.on_stream_loss)
        try:
            await transport.__aenter__()
            self.transport = transport
            self._reconciler = MT5Reconciler(
                transport.gateway.request, transport._contracts, self.account_id, self.base_currency,
                transport.report_source_time, transport.report_client_order_id, self.clock.timestamp_ns,
            )
            snapshot, _ = await self._snapshot()
            reports = tuple(snapshot.positions)
            actual = tuple((str(r.instrument_id.symbol), int(str(r.venue_position_id)),
                            0 if r.position_side == m.PositionSide.LONG else 1, r.quantity.as_decimal())
                           for r in reports)
            expected = (transport.recovered_position,) if transport.recovered_position else ()
            if actual != expected or any(self._is_open(order) for order in snapshot.orders):
                raise MT5GatewayError("NOT_FLAT", "MT5 startup inventory changed during reconciliation")
            account = self._project_account(transport.gateway.account)
            for contract in transport._contracts.values():
                self._handle_instrument(contract.instrument)
            self._emit_funds(account)
            if self.options.on_startup_positions is not None:
                self.options.on_startup_positions(reports)
        except BaseException as error:
            LOG.error(
                "MT5 execution client connection failed: %s: %s",
                type(error).__name__,
                error,
                exc_info=error,
            )
            print(
                f"MT5 execution client connection failed: {type(error).__name__}: {error}",
                file=sys.stderr,
                flush=True,
            )
            await transport.__aexit__()
            self.transport = self._reconciler = None
            raise

    async def _disconnect(self):
        transport, self.transport = self.transport, None
        self._reconciler = None
        self._sessions.clear()
        task, self._account_observation_task = self._account_observation_task, None
        self._account_observation_needed = False
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if transport is not None:
            await transport.__aexit__()

    def _project_account(self, account):
        profile = self.options.profile
        if (account["login"], account["server"], account["trade_mode"], account["margin_mode"],
                account["currency"]) != (profile.login, profile.server, 0, self.options.margin_mode,
                                          self.options.currency):
            raise MT5GatewayError("ACCOUNT_MISMATCH", "Unexpected account during MT5 funds reporting")
        equity, margin, free = (number(account[name]) for name in ("equity", "margin", "margin_free"))
        currency = self.base_currency
        step = Decimal(1).scaleb(-currency.precision)
        if margin < 0 or abs(equity - margin - free) > step:
            raise ValueError("MT5 account equity and margin do not reconcile")
        # Round first to preserve the native total = locked + free invariant.
        total, locked = equity.quantize(step), margin.quantize(step)
        balance = m.AccountBalance(m.Money.from_decimal(total, currency),
                                   m.Money.from_decimal(locked, currency),
                                   m.Money.from_decimal(total - locked, currency))
        # Broker-neutral account block (generic ACCOUNT_OBSERVATION v2): the only record of this sample
        # (log volume: the broker-shaped ``mt5_funds`` / ``mt5_open_positions`` copies are no longer written). ``account_ts_ns`` is stamped
        # by ``_emit_funds`` with the event clock; positions are added by ``_observe_account``.
        v2 = {"version": 2,
              "account": {"currency": account["currency"], "equity": str(equity), "available_margin": str(free),
                          "margin_used": str(margin)},
              "positions_complete": False}
        if account.get("balance") is not None:
            try:
                v2["account"]["balance"] = format(number(account["balance"]), "f")
            except ValueError:
                # An unavailable native cash balance leaves the other account facts usable.
                pass
        profit = account.get("profit")
        if profit is not None:
            try:
                profit = number(profit)
            except ValueError:
                profit = None
            if profit is not None:
                v2["account"]["unrealized_pnl"] = str(profit)
        return balance, {"account_facts": v2}

    def _emit_funds(self, account, *, source_ns=None):
        balance, raw = account
        if source_ns is None:
            source_ns = self.clock.timestamp_ns()
        raw["account_facts"]["account_ts_ns"] = source_ns
        self.generate_account_state([balance], [], True, source_ns, raw)

    async def _query_account(self, command):
        # The periodic request can share an already running observation.
        await asyncio.shield(self._schedule_account_observation(after_fill=False))

    def _schedule_account_observation(self, *, after_fill=True):
        if self.transport is None:
            raise MT5GatewayError("DISCONNECTED", "MT5 account is not connected")
        task = self._account_observation_task
        if task is None or task.done():
            self._account_observation_needed = True
            task = asyncio.create_task(self._read_account_observations(self.transport.gateway))
            task.add_done_callback(self._report_account_observation_failure)
            self._account_observation_task = task
        elif after_fill:
            # Any number of fills during a read require only one follow-up.
            self._account_observation_needed = True
        return task

    @staticmethod
    def _report_account_observation_failure(task):
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            code = error.code if isinstance(error, MT5GatewayError) else type(error).__name__
            LOG.warning("MT5 account observation failed: %s", code)

    async def _read_account_observations(self, gateway):
        while self._account_observation_needed:
            self._account_observation_needed = False
            await self._observe_account(gateway)

    async def _observe_account(self, gateway):
        requested_at = time.time_ns()
        response = await gateway.request("account", {"with_full_positions": True})
        received_at = time.time_ns()
        position_clock = None
        bundled = isinstance(response, dict) and "account" in response
        if bundled:
            account = response["account"]
            observed_ns = response.get("account_ts_ns")
            position_clock = response.get("positions_ts_ns")
            if (type(observed_ns) is not int or type(position_clock) is not int
                    or not requested_at <= observed_ns <= position_clock <= received_at):
                raise ValueError("Unproven MT5 account and positions timestamps")
            positions = response.get("positions")
        else:
            account = response
            observed_ns = self.clock.timestamp_ns()
        funds = self._project_account(account)
        try:
            if not bundled:
                async with asyncio.timeout(3):
                    positions = await gateway.request("positions")
                position_clock = self.clock.timestamp_ns()
            proof = self._open_position_evidence(gateway, account, observed_ns, positions,
                                                 position_clock)
        except (MT5GatewayError, TimeoutError, KeyError, TypeError, ValueError):
            proof = None
        if proof is not None:
            funds[1]["account_facts"].update(self._positions_v2(gateway, proof))
        if not self._account_observation_needed:
            self._emit_funds(funds, source_ns=observed_ns)

    def _positions_v2(self, gateway, proof):
        """Valued position list of the observation: entry notional per position (open_price)."""
        items = []
        for row in proof["positions"]:
            spec = gateway.instruments[row["symbol"]]
            size = number(row["contract_size"])
            quantity = number(row["volume"]) * size
            price = number(row["price_open"])
            entry = {
                "instrument": f"{row['symbol']}.{self.venue}", "side": "BUY" if row["type"] == 0 else "SELL",
                "qty": format(quantity, "f"), "avg_price": format(price, "f"),
                "market_value": format(quantity * price, "f"),
                "valuation": {"method": "open_price", "ccy": row["profit_currency"], "ts": proof["positions_ts_ns"]},
            }
            if row.get("identifier") is not None:
                entry["position_id"] = str(row["identifier"])
            if row.get("price_current") is not None:
                entry["mark_price"] = format(number(row["price_current"]), "f")
            items.append(entry)
        return {"positions": items, "positions_complete": True,
                "positions_ts_ns": proof["positions_ts_ns"], "positions_method": "open_price"}

    def _open_position_evidence(self, gateway, account, observed_ns, positions, position_clock):
        # A successful native positions_get with no arguments covers the account.
        if not isinstance(positions, list) or len(positions) > 128:
            return None
        rows = []
        for item in positions:
            symbol = item["symbol"]
            spec = gateway.instruments.get(symbol)
            if spec is None:
                return None
            entry = {
                "identifier": item["identifier"], "symbol": symbol, "type": item["type"],
                "volume": str(number(item["volume"])), "price_open": str(number(item["price_open"])),
                "contract_size": str(number(spec["trade_contract_size"])),
                "profit_currency": spec["currency_profit"],
            }
            if item.get("price_current") is not None:
                try:
                    current = number(item["price_current"])
                except ValueError:
                    current = None
                if current is not None and current > 0:
                    entry["price_current"] = str(current)
            rows.append(entry)
        return {
            "schema_version": 1, "scope": "full_account", "account_id": account["login"],
            "server": account["server"], "currency": account["currency"], "account_ts_ns": observed_ns,
            "positions_ts_ns": position_clock, "positions": rows,
        }

    @staticmethod
    def _time_ns(value):
        if type(value) is int and value >= 0:
            return value
        if isinstance(value, datetime) and value.tzinfo is not None:
            return int(value.timestamp() * 1_000_000_000)
        raise ValueError("MT5 history requires an explicit UTC time bound")

    @staticmethod
    def _is_open(order):
        return order.order_status in {
            m.OrderStatus.SUBMITTED, m.OrderStatus.ACCEPTED, m.OrderStatus.PARTIALLY_FILLED,
            m.OrderStatus.PENDING_UPDATE, m.OrderStatus.PENDING_CANCEL,
        }

    async def _snapshot(self, *, start=None, end=None, lookback_mins=None):
        if self.transport is None or self._reconciler is None:
            raise MT5GatewayError("DISCONNECTED", "MT5 reconciliation is not connected")
        end = time.time_ns() if end is None else self._time_ns(end)
        lookback = lookback_mins
        if lookback is None:
            lookback = 5 if self.options.recover_owned_position else 24 * 60
        if type(lookback) is not int or not 0 < lookback <= 30 * 24 * 60:
            raise ValueError("Invalid bounded MT5 reconciliation lookback")
        start = max(0, end - lookback * 60_000_000_000) if start is None else self._time_ns(start)
        if not 0 <= start < end or end - start > 30 * 86_400_000_000_000:
            raise ValueError("MT5 reconciliation requires at most 30 days of ordered UTC history")
        start_seconds = start // 1_000_000_000
        end_seconds = (end + 999_999_999) // 1_000_000_000
        async with self.transport._lock, asyncio.timeout(self.options.timeout):
            snapshot = await self._reconciler.snapshot({"start": start_seconds, "end": end_seconds})
            if self.options.recover_owned_position and any(order.client_order_id is None for order in snapshot.orders):
                raise MT5GatewayError("UNPROVEN_ORDER", "Strategy recovery requires journal-bound order history")
        return snapshot, start

    async def daily_settlement(self, window):
        """``tl_store.settlement.DailySettlementSource``: the window's fills as a day **summary** (count and totals,
        split open/close, with the broker's own profit/swap/fee), open positions, account and non-trading cash flows.
        Deals are fetched once (pages the gateway refuses as too large are halved) and feed both the summary and the
        flows. Read-only; any failed part is ``None`` with ``complete`` false (never raises)."""
        from ..settlement import collect
        from .daily_settlement import build_flows, fetch_window, summarize_deals

        start_s = window.from_ns // 10**9
        end_s = (window.to_ns + 10**9 - 1) // 10**9
        fetched = {}

        async def deals():
            if "rows" not in fetched:
                if self.transport is None:
                    raise MT5GatewayError("DISCONNECTED", "MT5 settlement is not connected")
                async with self.transport._lock, asyncio.timeout(self.options.timeout):
                    fetched["rows"] = await fetch_window(self.transport.gateway, start_s, end_s)
            return fetched["rows"]

        async def reports():
            summary = summarize_deals(await deals(), self._reconciler.units_of)
            async with self.transport._lock, asyncio.timeout(self.options.timeout):
                positions = await self._reconciler.open_positions()
            return summary, positions

        async def flows():
            return tuple(build_flows(await deals(), ccy=self.options.currency))

        async def account():
            if self.transport is None:
                raise MT5GatewayError("DISCONNECTED", "MT5 settlement is not connected")
            async with self.transport._lock, asyncio.timeout(self.options.timeout):
                raw = await self.transport.gateway.request("account")
            balance, _ = self._project_account(raw)
            now = self.clock.timestamp_ns()
            return m.AccountState(self.account_id, m.AccountType.MARGIN, [balance], [], True, UUID4(), now, now,
                                  base_currency=self.base_currency)

        return await collect(reports=reports, flows=flows, account=account)

    async def _generate_mass_status(self, lookback_mins):
        snapshot, start = await self._snapshot(lookback_mins=lookback_mins)
        status = m.ExecutionMassStatus(self._native_client_id, self.account_id, self.venue,
                                       self.clock.timestamp_ns())
        status.add_order_reports(list(snapshot.orders))
        status.add_fill_reports(list(snapshot.fills))
        status.add_position_reports(list(snapshot.positions))
        scoped = status.to_dict()
        scoped["lookback_start"] = start
        return m.ExecutionMassStatus.from_dict(scoped)

    @staticmethod
    def _match_order(order, command):
        return ((command.venue_order_id is None or order.venue_order_id == command.venue_order_id)
                and (command.client_order_id is None or order.client_order_id == command.client_order_id)
                and (command.instrument_id is None or order.instrument_id == command.instrument_id))

    async def _generate_order_status_report(self, command):
        if command.venue_order_id is None and command.client_order_id is None:
            raise ValueError("MT5 order report requires an exact order identifier")
        snapshot, _ = await self._snapshot()
        return next((order for order in snapshot.orders if self._match_order(order, command)), None)

    async def _generate_order_status_reports(self, command):
        snapshot, _ = await self._snapshot(start=command.start, end=command.end)
        return [order for order in snapshot.orders
                if (command.instrument_id is None or order.instrument_id == command.instrument_id)
                and (not command.open_only or self._is_open(order))]

    async def _generate_fill_reports(self, command):
        snapshot, _ = await self._snapshot(start=command.start, end=command.end)
        start = self._time_ns(command.start) if command.start is not None else 0
        end = self._time_ns(command.end) if command.end is not None else 2**64 - 1
        return [fill for fill in snapshot.fills
                if (command.instrument_id is None or fill.instrument_id == command.instrument_id)
                and (command.venue_order_id is None or fill.venue_order_id == command.venue_order_id)
                and start <= fill.ts_event <= end]

    async def _generate_position_status_reports(self, command):
        snapshot, _ = await self._snapshot(start=command.start, end=command.end)
        return [position for position in snapshot.positions
                if command.instrument_id is None or position.instrument_id == command.instrument_id]

    async def _query_order(self, command):
        if command.venue_order_id is None and command.client_order_id is None:
            raise ValueError("MT5 order query requires an exact order identifier")
        snapshot, _ = await self._snapshot()
        order = next((order for order in snapshot.orders if self._match_order(order, command)), None)
        if order is not None:
            self._handle_report(order, [fill for fill in snapshot.fills if fill.venue_order_id == order.venue_order_id])

    def _market_options(self, command):
        order = command.order
        if (order.order_type != m.OrderType.MARKET
                or order.time_in_force not in (m.TimeInForce.IOC, m.TimeInForce.FOK)
                or order.side not in (m.OrderSide.BUY, m.OrderSide.SELL)
                or order.is_quote_quantity or getattr(order, "is_post_only", False)
                or order.contingency_type != m.ContingencyType.NO_CONTINGENCY
                or getattr(order, "exec_algorithm_id", None) is not None
                or getattr(order, "linked_order_ids", None) or getattr(order, "order_list_id", None)
                or getattr(order, "parent_order_id", None) or command.params):
            raise ValueError("Only plain MT5 market IOC/FOK is supported")
        symbol = order.instrument_id.symbol.value
        if order.instrument_id.venue != self.venue or symbol not in self.options.profile.symbols:
            raise ValueError("Order is outside the exact MT5 instrument binding")
        position_id = command.position_id
        if order.is_reduce_only:
            if position_id is None:
                raise ValueError("Reduce-only requires an owned MT5 position")
            position = self.cache.position(position_id)
            if (position is None or position.account_id != self.account_id
                    or position.instrument_id != order.instrument_id
                    or position.strategy_id != order.strategy_id):
                raise ValueError("Position does not belong to this MT5 account, instrument and strategy")
            position_id = int(str(position_id))
        elif position_id is not None:
            raise ValueError("Position-targeted MT5 orders must be reduce-only")
        return symbol, order.side.name, order.quantity.as_decimal(), order.time_in_force.name, position_id

    async def _market_closed_reason(self, symbol, reduce_only):
        """Why the venue would refuse a new order now (market closed), or None. An unreadable table never blocks."""
        cached = self._sessions.get(symbol)
        if cached is None or cached[0] <= time.monotonic():
            try:
                report = await self.transport.gateway.request("symbol_sessions", {"symbol": symbol})
            except MT5GatewayError:
                return None
            cached = self._sessions[symbol] = (time.monotonic() + SESSION_CACHE_SECONDS, report)
        return order_block_reason(cached[1], self.clock.timestamp_ns(), reduce_only)

    async def _submit_order(self, command):
        if self.transport is None:
            raise MT5GatewayError("DISCONNECTED", "MT5 execution is not connected")
        order = command.order
        placed = False

        def publish_placed(ticket, stamp):
            nonlocal placed
            self.generate_order_accepted(order, m.VenueOrderId(str(ticket)), stamp)
            placed = True

        try:
            symbol, side, quantity, tif, position_id = self._market_options(command)
            closed = await self._market_closed_reason(symbol, order.is_reduce_only)
            if closed is not None:
                # Nautilus semantics: the venue refuses while the market is closed; nothing reaches the gateway.
                self.generate_order_submitted(order)
                self.generate_order_rejected(order, closed, self.clock.timestamp_ns(), False)
                return
            outcome = await self.transport.submit(
                symbol, side, quantity, tif, str(order.client_order_id),
                position_id=position_id, on_submitted=lambda: self.generate_order_submitted(order),
                on_placed=publish_placed,
                on_submit_response=self.on_submit_response,
                on_confirmed=lambda outcome: self._publish_outcome(order, symbol, outcome, placed=placed),
            )
        except DuplicateMT5Intent:
            raise
        except (ValueError, MT5PreSendError) as error:
            # Both are raised before the intent is journaled or sent; nothing is left in flight.
            self.generate_order_denied(order, str(error))
            return
        # Submit has queued the native fill and committed the intent. This
        # observation never waits inside the execution path.
        if outcome.fills and self.transport is not None:
            self._schedule_account_observation()

    async def _cancel_order(self, command):
        order = self.cache.order(command.client_order_id)
        venue = command.venue_order_id or self.cache.venue_order_id(command.client_order_id)
        if (order is None or order.trader_id != command.trader_id
                or order.strategy_id != command.strategy_id or order.instrument_id != command.instrument_id
                or command.instrument_id.venue != self.venue or command.params):
            raise ValueError("MT5 cancellation lacks a matching local order")
        await self._cancel_owned_order(order, venue)

    async def _cancel_owned_order(self, order, venue):
        if self.transport is None:
            raise MT5GatewayError("DISCONNECTED", "MT5 execution is not connected")
        try:
            if venue is None or order.venue_order_id not in (None, venue):
                raise ValueError("MT5 cancellation lacks an exact venue ticket")
            reason = await self.transport.cancel(order.instrument_id.symbol.value,
                                                 str(order.client_order_id), int(str(venue)))
        except ValueError as error:
            reason = str(error)
        if reason is not None:
            self.generate_order_cancel_rejected(order, venue, reason, self.clock.timestamp_ns())

    async def _cancel_all_orders(self, command):
        if command.params or command.instrument_id.venue != self.venue:
            raise ValueError("MT5 cancel-all requires an exact instrument scope")
        for order in self.cache.orders_open(venue=self.venue, instrument_id=command.instrument_id):
            if (order.trader_id == command.trader_id and order.strategy_id == command.strategy_id
                    and command.order_side in (None, m.OrderSide.NO_ORDER_SIDE, order.side)):
                await self._cancel_owned_order(order, order.venue_order_id)

    def _publish_outcome(self, order, symbol, outcome, *, placed):
        if outcome.status == "REJECTED":
            stamp = outcome.time_ns if outcome.time_ns is not None else self.clock.timestamp_ns()
            self.generate_order_rejected(order, f"MT5 rejected the order ({outcome.retcode or 'history'})",
                                         stamp, False)
            return
        venue_order = m.VenueOrderId(str(outcome.order_id))
        if not placed and outcome.status == "EXPIRED" and not outcome.fills:
            # Nautilus cannot apply Expired directly to Submitted. A recovery
            # transition enables terminal state without qualifying as an ack.
            self._handle_event(m.OrderAccepted(
                order.trader_id, order.strategy_id, order.instrument_id, order.client_order_id,
                venue_order, self.account_id, UUID4(), outcome.accepted_ns,
                self.clock.timestamp_ns(), True,
            ))
        elif not placed:
            # Nautilus requires the venue acceptance before any fill: an order the gateway never announced as
            # placed (an immediate market fill) is accepted here, at the broker's own order-setup time.
            self.generate_order_accepted(
                order, venue_order,
                outcome.accepted_ns if outcome.accepted_ns is not None else self.clock.timestamp_ns())
        instrument = self.transport._contracts[symbol].instrument
        for fill in outcome.fills:
            qty = m.Quantity.from_str(format(fill.quantity, f".{instrument.size_precision}f"))
            px = m.Price.from_str(format(fill.price, f".{instrument.price_precision}f"))
            self.generate_order_filled(
                order, venue_order, m.PositionId(str(fill.position_id)), m.TradeId(str(fill.trade_id)),
                qty, px, instrument.quote_currency, m.Money.from_decimal(fill.commission, self.base_currency),
                m.LiquiditySide.NO_LIQUIDITY_SIDE, fill.time_ns,
            )
        if outcome.status == "CANCELED":
            self.generate_order_canceled(order, venue_order, outcome.time_ns)
        if outcome.status == "EXPIRED":
            self.generate_order_expired(order, venue_order, outcome.time_ns)


class MT5ExecutionClientFactory(ExecutionClientFactory):
    _tradelearn_order_groups = False
    # Needs account polling: it publishes one AccountState at connect but not on its own afterwards.
    _tradelearn_account_poll = True

    def __init__(self, options, *, qualification_only=False, on_stream_loss=None):
        if not isinstance(options, (MT5ExecutionConfig, MT5ReadOnlyExecutionConfig)):
            raise TypeError("MT5 execution client configuration required")
        self.options = options
        self.qualification_only = qualification_only
        self.on_stream_loss = on_stream_loss
        self.on_submit_response = None

    def create(self, *, name, config, cache, clock, trader_id):
        if isinstance(self.options, MT5ReadOnlyExecutionConfig):
            if self.qualification_only:
                raise ValueError("A read-only observation client cannot be a strategy qualification client")
            return MT5ReadOnlyExecutionClient(
                name=name, config=config, cache=cache, clock=clock, trader_id=trader_id,
                venue=m.Venue("MT5"), account_id=m.AccountId(f"MT5-{self.options.profile.login}"),
                account_type=m.AccountType.MARGIN, oms_type=m.OmsType.HEDGING,
                base_currency=m.Currency.from_str(self.options.currency), options=self.options,
            )
        return MT5ExecutionClient(
            name=name, config=config, cache=cache, clock=clock, trader_id=trader_id,
            venue=m.Venue("MT5"), account_id=m.AccountId(f"MT5-{self.options.profile.login}"),
            account_type=m.AccountType.MARGIN, oms_type=m.OmsType.HEDGING,
            base_currency=m.Currency.from_str(self.options.currency), options=self.options,
            qualification_only=self.qualification_only, on_stream_loss=self.on_stream_loss,
            on_submit_response=self.on_submit_response,
        )
