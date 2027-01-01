"""The TradeLearn this adapter collection needs when TradeLearn drives it."""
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
