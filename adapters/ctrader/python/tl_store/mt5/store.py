"""MT5 discovery, inert assembly and explicit Demo read-only qualification."""

from dataclasses import dataclass
import ipaddress
from pathlib import Path
from urllib.parse import urlsplit

from nautilus_trader.common import Environment
from nautilus_trader.config import StrategyConfig
from nautilus_trader.live import LiveNodeConfig, SubmissionRecoveryPolicy
from nautilus_trader.model import AssetClass, BarType, InstrumentId, OmsType, StrategyId, Symbol, Venue

from .execution import MT5ExecutionConfig
from .gateway import GatewayProfile, LOCAL_SERVICES, MT5Gateway
from .market_data import MT5DataClientFactory
from .native_execution import MT5ExecutionClientFactory
from .readonly import MT5ReadOnlyConfig


PRIVATE_V4 = tuple(map(ipaddress.ip_network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")))


def private_endpoint(profile):
    if not isinstance(profile, GatewayProfile):
        raise TypeError("MT5 gateway profile required")
    endpoint = urlsplit(profile.endpoint)
    host = endpoint.hostname
    if host not in LOCAL_SERVICES:
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            raise ValueError("MT5 Store requires an explicit private gateway endpoint") from None
        if not address.is_loopback and not (address.version == 4 and any(address in net for net in PRIVATE_V4)):
            raise ValueError("MT5 Store requires an explicit private gateway endpoint")
    if endpoint.path not in {"", "/"}:
        raise ValueError("MT5 Store requires a dedicated private gateway listener")
    if host in {"localhost", "::1"} or (host not in LOCAL_SERVICES and ipaddress.ip_address(host).is_loopback):
        host = "loopback"
    return host, endpoint.port or (443 if endpoint.scheme == "wss" else 80)


@dataclass(frozen=True)
class MT5StoreConfig:
    market_data: MT5ReadOnlyConfig
    execution: MT5ExecutionConfig
    node_config: LiveNodeConfig
    state_dir: Path
    strategy_config: StrategyConfig | None = None
    allow_demo_read: bool = False

    def __post_init__(self):
        if type(self.allow_demo_read) is not bool:
            raise ValueError("MT5 Demo read qualification requires an explicit boolean")
        if not isinstance(self.market_data, MT5ReadOnlyConfig) or not isinstance(self.execution, MT5ExecutionConfig):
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


def build_adapter(config):
    """Produce an inert API 2 binding. Execution remains unqualified."""
    if not isinstance(config, MT5StoreConfig):
        raise TypeError("MT5StoreConfig required")
    profile = config.execution.profile
    symbol, = profile.symbols
    instrument_id = InstrumentId(Symbol(symbol), Venue("MT5"))
    supported = BarType.from_str(f"{instrument_id}-1-SECOND-MID-INTERNAL")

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
        strategy_config=config.strategy_config or StrategyConfig(
            strategy_id=StrategyId("MT5ICSECOND-001"), oms_type=OmsType.HEDGING),
        data_factories={"MT5": MT5DataClientFactory(config.market_data, AssetClass.CRYPTOCURRENCY,
                                                  qualification_only=not config.allow_demo_read,
                                                  expected_currency=config.execution.currency)},
        exec_factories={"MT5": MT5ExecutionClientFactory(config.execution, qualification_only=True)},
        validate_feed=validate_feed, compile_feed=compile_feed,
    )
