"""Unified NautilusStore adapter assembly. No application strategy or deployment imports."""
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Callable
from nautilus_trader.live import LiveNodeConfig
from nautilus_trader.config import StrategyConfig
from .config import CTraderConfig, CTraderCredentials
from .._feed import compile_quote_bar, validate_quote_bar
from .._tradelearn import require_tradelearn

_OLD_FLAT = {
    'practice': 'ctrader 的参数 practice 已改名为 demo：模拟环境写 demo=True，实盘写 demo=False',
    'client_id': 'ctrader 的 client_id 写在 credentials 里：credentials={"client_id": ..., "client_secret": ..., "access_token": ..., "refresh_token": ...}',
    'client_secret': 'ctrader 的 client_secret 写在 credentials 里：credentials={"client_id": ..., "client_secret": ..., "access_token": ..., "refresh_token": ...}',
    'access_token': 'ctrader 的 access_token 写在 credentials 里：credentials={"client_id": ..., "client_secret": ..., "access_token": ..., "refresh_token": ...}',
    'refresh_token': 'ctrader 的 refresh_token 写在 credentials 里：credentials={"client_id": ..., "client_secret": ..., "access_token": ..., "refresh_token": ...}',
}
_CREDENTIAL_KEYS = ('client_id', 'client_secret', 'access_token', 'refresh_token')


def _login(account):
    if type(account) is bool or account is None:
        raise ValueError('ctrader 参数 account 要是字符串或整数')
    if type(account) is int:
        login = account
    elif type(account) is str and account.isdigit() and account == str(int(account)):
        login = int(account)
    else:
        raise ValueError('ctrader 参数 account 要是字符串或整数')
    if login <= 0:
        raise ValueError('Positive account login required')
    return login


@dataclass(frozen=True)
class CTraderStoreConfig:
    options: CTraderConfig
    node_config: LiveNodeConfig
    strategy_config: StrategyConfig | None = None
    state_dir: str | Path = '.tradelearn/ctrader'
    account_provider: Callable | None = None

    def __post_init__(self):
        if not isinstance(self.options, CTraderConfig):
            raise TypeError('CTraderConfig options required')
        if not isinstance(self.node_config, LiveNodeConfig):
            raise TypeError('official LiveNodeConfig required')
        if (set(self.node_config.data_clients) != {'CTRADER'}
                or set(self.node_config.exec_clients) != {'CTRADER'}):
            raise ValueError('exact CTRADER data/execution client configuration required')
        if self.strategy_config is not None and not isinstance(self.strategy_config, StrategyConfig):
            raise TypeError('official StrategyConfig required')
        if self.account_provider is not None and not callable(self.account_provider):
            raise TypeError('account_provider must be callable')


def build_adapter(config=None, *, account=None, demo=None, credentials=None,
                  client_id=None, client_secret=None, access_token=None, refresh_token=None, practice=None,
                  token_state=None, token_role=None, grant_id=None,
                  trader_id=None, strategy_id=None, economics=None, require_flat_on_connect=None,
                  queue_capacity=None, max_history_records=None, history_lookback_ms=None,
                  request_timeout_ms=None, evidence_spill_dir=None, evidence_hot_terminal=None,
                  evidence_spill_batch=None, evidence_spill_max_bytes=None):
    """Return versioned assembly data for the one TL NautilusStore; never connect."""
    old = {name: value for name, value in dict(
        practice=practice, client_id=client_id, client_secret=client_secret,
        access_token=access_token, refresh_token=refresh_token).items() if value is not None}
    if old:
        raise ValueError(_OLD_FLAT[next(iter(old))])
    simple = any(value is not None for value in
                 (account, demo, credentials, token_state, token_role, grant_id, trader_id, strategy_id, economics,
                  require_flat_on_connect, queue_capacity, max_history_records,
                  history_lookback_ms, request_timeout_ms, evidence_spill_dir, evidence_hot_terminal,
                  evidence_spill_batch, evidence_spill_max_bytes))
    if simple:
        if config is not None:
            raise ValueError('simple and native adapter config are mutually exclusive')
        if type(demo) is not bool:
            raise ValueError('ctrader 要写明参数 demo：模拟环境 demo=True，实盘 demo=False')
        login = _login(account)
        wanted = 'ctrader 参数 credentials 要写成 {"client_id": ..., "client_secret": ..., "access_token": ..., "refresh_token": ...}'
        if not isinstance(credentials, dict) or set(credentials) - set(_CREDENTIAL_KEYS):
            raise ValueError(wanted)
        seed = {name: credentials.get(name) for name in _CREDENTIAL_KEYS}
        if not isinstance(seed['client_id'], str) or not seed['client_id'] or not isinstance(seed['client_secret'], str) or not seed['client_secret']:
            raise ValueError(wanted)
        managed = token_role == 'follower' or (token_state is not None and grant_id is not None and seed['access_token'] is None and seed['refresh_token'] is None)
        if not managed and (seed['access_token'] is None or seed['refresh_token'] is None
                            or not isinstance(seed['access_token'], str) or not seed['access_token']
                            or not isinstance(seed['refresh_token'], str) or not seed['refresh_token']):
            raise ValueError(wanted)
        from nautilus_trader.config import DataClientConfig, ExecutionClientConfig
        from nautilus_trader.live import LiveDataEngineConfig
        from nautilus_trader.common import Environment
        from nautilus_trader.model import TraderId, StrategyId, OmsType
        creds = CTraderCredentials(seed['client_id'], seed['client_secret'], seed['access_token'], seed['refresh_token'],
            state_path=token_state, grant_id=grant_id,
            role='owner' if token_role is None else token_role)
        transport = {name: value for name, value in dict(
            economics=economics, require_flat_on_connect=require_flat_on_connect,
            queue_capacity=queue_capacity, max_history_records=max_history_records,
            history_lookback_ms=history_lookback_ms, request_timeout_ms=request_timeout_ms,
            evidence_spill_dir=evidence_spill_dir, evidence_hot_terminal=evidence_hot_terminal,
            evidence_spill_batch=evidence_spill_batch, evidence_spill_max_bytes=evidence_spill_max_bytes).items()
            if value is not None}
        config = CTraderStoreConfig(
            options=CTraderConfig(expected_login=login, symbols=(), credentials=creds,
                                  resolve_asset_classes=True, live=not demo, **transport),
            node_config=LiveNodeConfig(trader_id=TraderId('TL-001' if trader_id is None else trader_id),
                environment=Environment.SANDBOX if demo else Environment.LIVE,
                data_engine=LiveDataEngineConfig(time_bars_build_with_no_updates=False),
                data_clients={'CTRADER': DataClientConfig()},
                exec_clients={'CTRADER': ExecutionClientConfig()}),
            # Without a strategy_id TradeLearn names the strategy after its class.
            strategy_config=StrategyConfig(strategy_id=None if strategy_id is None else StrategyId(strategy_id),
                                           oms_type=OmsType.HEDGING))
    if not isinstance(config, CTraderStoreConfig):
        raise TypeError('CTraderStoreConfig required')
    require_tradelearn()
    try:
        from tradelearn_runtime.store import NautilusStore
    except ImportError:
        raise RuntimeError('TradeLearn unified NautilusStore adapter API 2 required') from None
    if getattr(NautilusStore, '_tradelearn_store_adapter_api', None) != 2:
        raise RuntimeError('TradeLearn unified NautilusStore adapter API 2 required')
    if getattr(NautilusStore, '_tradelearn_store_interface', None) != 1:
        raise RuntimeError('TradeLearn Backtrader Store interface 1 required')
    from nautilus_trader.model import OmsType, StrategyId
    from .session import CTraderAccountSession
    from .factories import CTraderDataClientFactory, CTraderExecutionClientFactory

    session = CTraderAccountSession(config.options)
    strategy_config = config.strategy_config or StrategyConfig(oms_type=OmsType.HEDGING)
    data_factory = CTraderDataClientFactory(config.options, session)
    exec_factory = CTraderExecutionClientFactory(config.options, session)

    def validate_feed(value):
        validate_quote_bar(value, venue='CTRADER', symbols=session.options.symbols)

    def compile_feed(*, dataname, timeframe=3, compression=1, price='mid'):
        if (not isinstance(dataname, str) or not dataname or dataname.strip() != dataname
                or any(c in dataname for c in ('.', '\n', '\r', '\0'))):
            raise ValueError('Exact nonempty cTrader dataname required')
        bar = compile_quote_bar(dataname=dataname, venue='CTRADER', timeframe=timeframe,
                                compression=compression, price=price)
        if simple and dataname not in session.options.symbols:
            options = replace(session.options, symbols=(*session.options.symbols, dataname))
            session.options = data_factory.options = exec_factory.options = options
        elif not simple and dataname not in config.options.symbols:
            raise ValueError('subscription differs from configured cTrader symbols')
        return bar

    # Default broker values: the Store's standard native account projection (AccountBalance total/free of the
    # account state), the same for every adapter; an explicit provider is still honored.
    account_provider=config.account_provider if config.account_provider is not None else 'native'
    return dict(api_version=2, config=config.node_config,
        data_factories={'CTRADER': data_factory},
        exec_factories={'CTRADER': exec_factory},
        strategy_config=strategy_config, state_dir=config.state_dir,
        account_provider=account_provider,
        account_id=f'CTRADER-{config.options.expected_login}', validate_feed=validate_feed, compile_feed=compile_feed, close_adapter=session.close)
