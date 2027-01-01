"""The TradeLearn this adapter collection needs when TradeLearn drives it."""
import inspect
import re


def require_tradelearn():
    try:
        import tradelearn
    except ImportError:
        return  # standalone Nautilus use: nothing of TradeLearn is involved
    found = re.match(r'(\d+)\.(\d+)', str(getattr(tradelearn, '__version__', '')))
    if found and tuple(map(int, found.groups())) < (0, 6):
        raise RuntimeError(f'请升级 trade-learn 到 0.6.0（当前 {tradelearn.__version__}） / '
                           'this tl-store needs trade-learn 0.6.0 or newer, please upgrade trade-learn')


def require_store_prepare():
    """MT5 simple parameters rebuild profiles from getdata symbols at Store start."""
    require_tradelearn()
    try:
        from tradelearn_runtime.store import NautilusStore
    except ImportError:
        raise RuntimeError('mt5 简洁接入需要支持 prepare 的 trade-learn 0.7.0') from None
    source = inspect.getsource(NautilusStore)
    if 'self._prepare_feeds' not in source or "'prepare'" not in source:
        raise RuntimeError('mt5 简洁接入需要支持 prepare 的 trade-learn 0.7.0')
