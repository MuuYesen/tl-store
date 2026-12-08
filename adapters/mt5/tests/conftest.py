import time

import pytest


@pytest.fixture(autouse=True)
def fresh_fixture_stamp(monkeypatch):
    """Re-stamp FIXTURE_STAMP_MS per test: the 30 s live-clock window in _live_utc must not expire while a long session runs."""
    import test_execution
    import test_native_execution

    stamp = time.time_ns() // 1_000_000
    monkeypatch.setattr(test_execution, "FIXTURE_STAMP_MS", stamp)
    monkeypatch.setattr(test_native_execution, "FIXTURE_STAMP_MS", stamp)
