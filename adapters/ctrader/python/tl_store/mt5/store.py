"""MT5 discovery, inert assembly and independently configured Demo clients."""

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from nautilus_trader.common import Environment
from nautilus_trader.config import StrategyConfig
from nautilus_trader.live import LiveNodeConfig, SubmissionRecoveryPolicy
from nautilus_trader.model import AssetClass, BarType, InstrumentId, OmsType, Symbol, Venue

from .execution import MT5ExecutionConfig
from .gateway import MT5Gateway, private_endpoint
from .market_data import MT5DataClientFactory, MT5DataConfig
from .native_execution import MT5ExecutionClientFactory


@dataclass(frozen=True)
class MT5StoreConfig:
    market_data: MT5DataConfig
    execution: MT5ExecutionConfig
    node_config: LiveNodeConfig
    state_dir: Path
    strategy_config: StrategyConfig | None = None
    allow_demo_read: bool = False
    allow_demo_execution: bool = False
    on_stream_loss: Callable[[str], None] | None = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        if type(self.allow_demo_read) is not bool:
            raise ValueError("MT5 Demo read qualification requires an explicit boolean")
        if type(self.allow_demo_execution) is not bool:
            raise ValueError("MT5 Demo execution requires an explicit boolean")
        if self.allow_demo_execution and not self.allow_demo_read:
            raise ValueError("MT5 Demo execution requires the authenticated market data client")
        if not isinstance(self.market_data, MT5DataConfig) or not isinstance(self.execution, MT5ExecutionConfig):
            raise TypeError("Separate MT5 market data and execution configurations required")
        market, execution = self.market_data.profile, self.execution.profile
        market_listener = private_endpoint(market)
        if (market_listener == private_endpoint(execution) or self.market_data.token == self.execution.token):
            raise ValueError("MT5 requires distinct read-only and execution listeners and bearer tokens")
        if ((market.login, market.server, market.demo, market.symbols) !=
                (execution.login, execution.server, execution.demo, execution.symbols)
                or len(execution.symbols) != 1):
            raise ValueError("MT5 Store requires one exact demo account and a single identical instrument")
        # Gateway constructors validate authentication inputs without network or file operations.
        MT5Gateway(market, self.market_data.token, readonly=True)
        MT5Gateway(execution, self.execution.token, readonly=False, timeout=self.execution.timeout)
        node = self.node_config
        if (not isinstance(node, LiveNodeConfig) or node.environment != Environment.SANDBOX
                or set(node.data_clients) != {"MT5"} or set(node.exec_clients) != {"MT5"}):
            raise ValueError("MT5 Store requires the official sandbox node with exact MT5 data and execution configuration")
        engine = node.exec_engine
        if (engine.reconciliation is not True or engine.filter_position_reports
                or engine.submission_recovery_policy != SubmissionRecoveryPolicy.RETAIN_UNRESOLVED):
            raise ValueError("MT5 Store requires native reconciliation that retains unresolved submissions")
        if (not isinstance(self.state_dir, Path) or not self.state_dir.is_absolute()
                or self.execution.intent_path == self.state_dir
                or not self.execution.intent_path.is_relative_to(self.state_dir)
                or ".." in self.execution.intent_path.parts):
            raise ValueError("MT5 Store and its separate broker intent journal require an exact persistent state directory")
        if self.strategy_config is not None and (
            not isinstance(self.strategy_config, StrategyConfig) or self.strategy_config.oms_type != OmsType.HEDGING
        ):
            raise ValueError("MT5 Store requires an official hedging strategy configuration")


def _require_default_strategy_id():
    """Without a strategy_config the ID is left to TradeLearn; an older one would record it as the string "None"."""
    try:
        from tradelearn_runtime.store import NautilusStore
    except ImportError:
        return  # no TradeLearn: nothing can run this binding
    if getattr(NautilusStore, '_tradelearn_default_strategy_id', None) is not True:
        raise RuntimeError('upgrade trade-learn: this tl-store leaves the default strategy ID to TradeLearn')


def build_adapter(config):
    """Assemble the API 2 binding without opening either gateway connection."""
    if not isinstance(config, MT5StoreConfig):
        raise TypeError("MT5StoreConfig required")
    if config.strategy_config is None:
        _require_default_strategy_id()
    profile = config.execution.profile
    symbol, = profile.symbols
    instrument_id = InstrumentId(Symbol(symbol), Venue("MT5"))
    supported = BarType.from_str(f"{instrument_id}-1-SECOND-MID-INTERNAL")

    def notify(role):
        if config.on_stream_loss is not None:
            return lambda: config.on_stream_loss(role)
        return None

    def validate_feed(value):
        if not isinstance(value, BarType):
            raise TypeError("Official MT5 BarType required")
        if value != supported:
            raise ValueError("MT5 Store qualifies only the exact one-second internal mid feed")

    def compile_feed(*, dataname, timeframe=3, compression=1, price="mid"):
        if (dataname != symbol or type(timeframe) is not int or timeframe != 3
                or type(compression) is not int or compression != 1 or price != "mid"):
            raise ValueError("MT5 Store qualifies only the exact one-second internal mid feed")
        return supported

    return dict(
        api_version=2, config=config.node_config, state_dir=config.state_dir,
        account_id=f"MT5-{profile.login}",
        strategy_config=config.strategy_config or StrategyConfig(oms_type=OmsType.HEDGING),
        data_factories={"MT5": MT5DataClientFactory(config.market_data, AssetClass.CRYPTOCURRENCY,
                                                  qualification_only=not config.allow_demo_read,
                                                  expected_currency=config.execution.currency,
                                                  on_stream_loss=notify("collector"))},
        exec_factories={"MT5": MT5ExecutionClientFactory(
            config.execution, qualification_only=not config.allow_demo_execution,
            on_stream_loss=notify("execution"),
        )},
        validate_feed=validate_feed, compile_feed=compile_feed,
    )
