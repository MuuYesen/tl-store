"""Official NautilusTrader Python execution client for the MT5 demo market core."""

from decimal import Decimal

from nautilus_trader import model as m
from nautilus_trader.live.clients import ExecutionClient, ExecutionClientFactory

from .broker_clock import MT5BrokerClock
from .execution import DuplicateMT5Intent, MT5ExecutionConfig, MT5MarketExecution
from .gateway import MT5GatewayError
from .market_data import number


class MT5ExecutionClient(ExecutionClient):
    def __init__(self, *, options, qualification_only=False, **kwargs):
        super().__init__(**kwargs)
        self.options = options
        self.qualification_only = qualification_only
        self.transport = None

    async def _connect(self):
        if self.qualification_only:
            raise MT5GatewayError("QUALIFICATION_ONLY", "MT5 Store is limited to offline assembly")
        broker_clock = MT5BrokerClock()
        transport = MT5MarketExecution(self.options, broker_clock=broker_clock)
        try:
            await transport.__aenter__()
            self.transport = transport
            account = self._project_account(transport.gateway.account)
            for contract in transport._contracts.values():
                self._handle_instrument(contract.instrument)
            self._emit_funds(account)
        except BaseException:
            await transport.__aexit__()
            self.transport = None
            raise

    async def _disconnect(self):
        transport, self.transport = self.transport, None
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
        mt5 = {"equity": str(equity), "margin": str(margin), "margin_free": str(free)}
        return balance, {"mt5_funds": mt5}

    def _emit_funds(self, account):
        balance, raw = account
        self.generate_account_state([balance], [], True, self.clock.timestamp_ns(), raw)

    async def _query_account(self, command):
        if self.transport is None:
            raise MT5GatewayError("DISCONNECTED", "MT5 account is not connected")
        self._emit_funds(self._project_account(await self.transport.gateway.request("account")))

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

    async def _submit_order(self, command):
        if self.transport is None:
            raise MT5GatewayError("DISCONNECTED", "MT5 execution is not connected")
        order = command.order
        try:
            symbol, side, quantity, tif, position_id = self._market_options(command)
            await self.transport.submit(
                symbol, side, quantity, tif, str(order.client_order_id),
                position_id=position_id, on_submitted=lambda: self.generate_order_submitted(order),
                on_confirmed=lambda outcome: self._publish_outcome(order, symbol, outcome),
            )
        except DuplicateMT5Intent:
            raise
        except ValueError as error:
            self.generate_order_denied(order, str(error))
            return

    def _publish_outcome(self, order, symbol, outcome):
        if outcome.status == "REJECTED":
            stamp = outcome.time_ns if outcome.time_ns is not None else self.clock.timestamp_ns()
            self.generate_order_rejected(order, f"MT5 rejected the order ({outcome.retcode or 'history'})",
                                         stamp, False)
            return
        venue_order = m.VenueOrderId(str(outcome.order_id))
        self.generate_order_accepted(order, venue_order, outcome.accepted_ns)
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

    def __init__(self, options, *, qualification_only=False):
        if not isinstance(options, MT5ExecutionConfig):
            raise TypeError("MT5ExecutionConfig required")
        self.options = options
        self.qualification_only = qualification_only

    def create(self, *, name, config, cache, clock, trader_id):
        return MT5ExecutionClient(
            name=name, config=config, cache=cache, clock=clock, trader_id=trader_id,
            venue=m.Venue("MT5"), account_id=m.AccountId(f"MT5-{self.options.profile.login}"),
            account_type=m.AccountType.MARGIN, oms_type=m.OmsType.HEDGING,
            base_currency=m.Currency.from_str(self.options.currency), options=self.options,
            qualification_only=self.qualification_only,
        )
