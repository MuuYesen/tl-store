import sys
from types import SimpleNamespace

import pytest

from tl_store._tradelearn import require_tradelearn


@pytest.mark.parametrize("version", ["0.5.9", "0.2.9"])
def test_an_older_tradelearn_is_told_to_upgrade(monkeypatch, version):
    monkeypatch.setitem(sys.modules, "tradelearn", SimpleNamespace(__version__=version))
    with pytest.raises(RuntimeError, match="请升级 trade-learn 到 0.6.0"):
        require_tradelearn()


@pytest.mark.parametrize("module", [SimpleNamespace(__version__="0.6.0"), SimpleNamespace(__version__="1.0.0"), None])
def test_a_current_tradelearn_or_none_passes(monkeypatch, module):
    monkeypatch.setitem(sys.modules, "tradelearn", module)   # None: import raises ImportError
    require_tradelearn()
