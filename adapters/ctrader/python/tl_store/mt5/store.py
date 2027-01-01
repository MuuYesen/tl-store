"""MT5 discovery, inert assembly and independently configured Demo clients."""

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from nautilus_trader.common import Environment
from nautilus_trader.config import DataClientConfig, ExecutionClientConfig, StrategyConfig
from nautilus_trader.live import LiveExecutionEngineConfig, LiveNodeConfig, SubmissionRecoveryPolicy
from nautilus_trader.model import AssetClass, OmsType

from .._feed import compile_quote_bar, validate_quote_bar
from .._tradelearn import require_store_prepare, require_tradelearn
from .execution import MT5ExecutionConfig
from .gateway import GatewayProfile, MT5Gateway, ServerBinding, private_endpoint
from .market_data import MT5DataClientFactory, MT5DataConfig
from .native_execution import MT5ExecutionClientFactory

_OLD_FLAT = {
    "practice": 'mt5 的参数 practice 已改名为 demo：模拟环境写 demo=True，实盘写 demo=False',
    "server": "mt5 不接受参数 server；服务器名由网关 hello 回报 account_server",
    "token": 'mt5 的 token 写在 credentials 里：credentials={"data_token": ..., "trade_token": ...}',
    "data_token": 'mt5 的 data_token 写在 credentials 里：credentials={"data_token": ..., "trade_token": ...}',
    "trade_token": 'mt5 的 trade_token 写在 credentials 里：credentials={"data_token": ..., "trade_token": ...}',
}
_DEFAULT_DATA_URL = "ws://127.0.0.1:18765"
_DEFAULT_TRADE_URL = "ws://127.0.0.1:18766"
_PLACEHOLDER_SYMBOL = "PENDING"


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


def _login(account):
    if type(account) is bool or account is None:
        raise ValueError("mt5 参数 account 要是字符串或整数")
    if type(account) is int:
        login = account
    elif type(account) is str and account.isdigit() and account == str(int(account)):
        login = int(account)
    else:
        raise ValueError("mt5 参数 account 要是字符串或整数")
    if not 0 < login < 2**63:
        raise ValueError("An exact positive MT5 login is required")
    return login


def _node_config():
    from nautilus_trader.model import TraderId
    return LiveNodeConfig(
        trader_id=TraderId("TL-001"), environment=Environment.SANDBOX,
        exec_engine=LiveExecutionEngineConfig(
            reconciliation=True, submission_recovery_policy=SubmissionRecoveryPolicy.RETAIN_UNRESOLVED),
        data_clients={"MT5": DataClientConfig()}, exec_clients={"MT5": ExecutionClientConfig()},
    )


def _simple_config(*, login, data_url, trade_url, data_token, trade_token, currency, magic, state_dir, symbol, binding):
    data_profile = GatewayProfile(data_url, login, "", True, (symbol,),
                                  discover_server=True, server_binding=binding)
    trade_profile = GatewayProfile(trade_url, login, "", True, (symbol,),
                                   discover_server=True, server_binding=binding)
    return MT5StoreConfig(
        market_data=MT5DataConfig(data_profile, data_token),
        execution=MT5ExecutionConfig(trade_profile, trade_token, 2, magic, currency,
                                     state_dir / "mt5-broker.sqlite"),
        node_config=_node_config(),
        state_dir=state_dir,
        allow_demo_read=True,
        allow_demo_execution=True,
    )


def _assemble(config):
    profile = config.execution.profile
    symbol, = profile.symbols
    selected = {"symbol": None if symbol == _PLACEHOLDER_SYMBOL else symbol}

    def notify(role):
        if config.on_stream_loss is not None:
            return lambda: config.on_stream_loss(role)
        return None

    def validate_feed(value):
        names = () if selected["symbol"] is None else (selected["symbol"],)
        validate_quote_bar(value, venue="MT5", symbols=names)

    def compile_feed(*, dataname, timeframe=3, compression=1, price="mid"):
        if not isinstance(dataname, str) or not dataname or dataname.strip() != dataname:
            raise ValueError("Exact nonempty MT5 dataname required")
        if selected["symbol"] is None:
            selected["symbol"] = dataname
        elif dataname != selected["symbol"]:
            raise ValueError("subscription differs from configured MT5 symbols")
        return compile_quote_bar(dataname=dataname, venue="MT5", timeframe=timeframe,
                                 compression=compression, price=price)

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


def build_adapter(config=None, *, account=None, demo=None, credentials=None,
                  data_url=None, trade_url=None, currency=None, magic=None, state_dir=None,
                  practice=None, server=None, token=None, data_token=None, trade_token=None):
    """Assemble the API 2 binding without opening either gateway connection."""
    old = {name: value for name, value in dict(
        practice=practice, server=server, token=token, data_token=data_token, trade_token=trade_token,
    ).items() if value is not None}
    if old:
        raise ValueError(_OLD_FLAT[next(iter(old))])
    simple = any(value is not None for value in
                 (account, demo, credentials, data_url, trade_url, currency, magic, state_dir))
    if simple:
        if config is not None:
            raise ValueError("simple and native adapter config are mutually exclusive")
        require_store_prepare()
        if demo is not True:
            raise ValueError("mt5 目前只支持 demo=True")
        login = _login(account)
        if (not isinstance(credentials, dict) or set(credentials) != {"data_token", "trade_token"}
                or not all(isinstance(credentials[name], str) and credentials[name] for name in
                           ("data_token", "trade_token"))):
            raise ValueError('mt5 参数 credentials 要写成 {"data_token": ..., "trade_token": ...}')
        if credentials["data_token"] == credentials["trade_token"]:
            raise ValueError("MT5 requires distinct read-only and execution listeners and bearer tokens")
        data_url = _DEFAULT_DATA_URL if data_url is None else data_url
        trade_url = _DEFAULT_TRADE_URL if trade_url is None else trade_url
        if not isinstance(data_url, str) or not isinstance(trade_url, str):
            raise ValueError("mt5 参数 data_url/trade_url 要是字符串")
        currency = "USD" if currency is None else currency
        magic = 990000011 if magic is None else magic
        if state_dir is None:
            state_dir = Path.home() / ".tradelearn" / "mt5" / str(login)
        else:
            state_dir = Path(state_dir)
        if not state_dir.is_absolute():
            raise ValueError("MT5 Store and its separate broker intent journal require an exact persistent state directory")
        binding = ServerBinding()
        pending = dict(login=login, data_url=data_url, trade_url=trade_url,
                       data_token=credentials["data_token"], trade_token=credentials["trade_token"],
                       currency=currency, magic=magic, state_dir=state_dir, binding=binding)
        assembled = _assemble(_simple_config(**pending, symbol=_PLACEHOLDER_SYMBOL))

        def prepare(instrument_ids):
            ids = list(instrument_ids)
            if len(ids) != 1:
                raise ValueError("MT5 Store requires one exact demo account and a single identical instrument")
            symbol = ids[0].symbol.value if hasattr(ids[0], "symbol") else str(ids[0]).partition(".")[0]
            rebuilt = _assemble(_simple_config(**pending, symbol=symbol))
            return {name: rebuilt[name] for name in
                    ("config", "data_factories", "exec_factories", "strategy_config", "state_dir", "account_id")}

        assembled["prepare"] = prepare
        return assembled
    if not isinstance(config, MT5StoreConfig):
        raise TypeError("MT5StoreConfig required")
    require_tradelearn()
    return _assemble(config)
