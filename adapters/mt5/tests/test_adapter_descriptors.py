"""The adapter descriptors are valid, reachable through the entry-point group, and the observation registry reads them."""
import json
from importlib import resources

import pytest

from tl_store import observation_adapters as registry


def _load(name):
    return json.loads(resources.files("tl_store").joinpath("descriptors", f"{name}.json").read_text(encoding="utf-8"))


CTRADER, MT5 = _load("ctrader"), _load("mt5")


@pytest.mark.parametrize("descriptor", [MT5, CTRADER], ids=["mt5", "ctrader"])
def test_descriptor_matches_the_trade_learn_schema(descriptor):
    adapters = pytest.importorskip("leafquant_monitor.adapters")
    assert adapters.validate(descriptor) is descriptor


def test_descriptors_are_exposed_through_the_entry_point_group():
    from importlib.metadata import entry_points
    names = {point.name for point in entry_points(group="tradelearn.adapter_descriptors")}
    if not names:
        pytest.skip("tl-store distribution metadata with the descriptor entry points not installed")
    assert {"mt5", "ctrader"} <= names


def test_the_mt5_registry_row_is_built_from_the_descriptor():
    adapter = registry._mt5(endpoint="ws://127.0.0.1:1", login=99000001, server="Srv-Demo", demo=True,
                            currency="USD", symbols=["BTCUSD"], token="x" * 32)
    assert (adapter.venue, adapter.success_account_id, adapter.bar_price, adapter.volume_unit) == (
        MT5["venue"], "MT5-99000001", MT5["bar_price"], MT5["quantity_unit"]["kind"])
    assert adapter.account_identity == "MT5:demo:Srv-Demo:99000001"
    assert adapter.instruments == ("BTCUSD.MT5",)


def test_the_ctrader_templates_come_from_the_descriptor():
    venue, account_id, bar_price, unit, identity = registry._from(
        CTRADER, login=100001, native_account_id=42, environment="live")
    assert (venue, account_id, bar_price, unit) == ("CTRADER", "CTRADER-100001", CTRADER["bar_price"],
                                                    CTRADER["quantity_unit"]["kind"])
    assert identity == "CTRADER:live:42:100001"


def test_descriptor_entry_points_are_valid_object_references():
    """Strict importlib_metadata (>=8) validates every entry point value on construction: a file path breaks all entry_points() calls."""
    import tomllib
    from importlib.metadata import EntryPoint
    from pathlib import Path

    pyproject = tomllib.loads(next(p for p in Path(__file__).resolve().parents if (p / "pyproject.toml").is_file()).joinpath("pyproject.toml").read_text(encoding="utf-8"))
    group = pyproject["project"]["entry-points"]["tradelearn.adapter_descriptors"]
    assert set(group) == {"ctrader", "mt5"}
    for name, value in group.items():
        point = EntryPoint(name=name, value=value, group="tradelearn.adapter_descriptors")
        assert point.module == "tl_store.descriptors" and point.attr == name
        assert resources.files("tl_store").joinpath("descriptors", f"{point.attr}.json").is_file()
