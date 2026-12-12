from decimal import Decimal

import pytest

from tl_store.observation_metadata import ObservationMetadata


def test_payload_round_trip_through_the_official_custom_data_type():
    metadata = ObservationMetadata(
        "fill", ("ACCOUNT-001", "TRADE-1"), 120, 130,
        {"realized_pnl": Decimal("-23.001"), "swap": Decimal("0"), "fee": None},
        {"fee": "source_unavailable"},
    )

    data = metadata.as_nautilus_data()
    assert data.ts_event == 120
    assert data.ts_init == 130
    assert ObservationMetadata.from_nautilus_data(data) == metadata
    assert ObservationMetadata.from_dict(metadata.to_dict()) == metadata
    assert metadata.to_dict()["fields"] == {"realized_pnl": "-23.001", "swap": "0", "fee": None}


@pytest.mark.parametrize(
    "fields, missing",
    [
        ({"fee": None}, {}),
        ({"fee": Decimal("0")}, {"fee": "source_unavailable"}),
        ({"fee": Decimal("NaN")}, {}),
        ({"fee": 0.1}, {}),
        ({"broker_specific_raw_payload": "raw"}, {}),
    ],
)
def test_unknown_values_and_nonstandard_fields_are_rejected(fields, missing):
    with pytest.raises(ValueError):
        ObservationMetadata("fill", ("ACCOUNT-001", "TRADE-1"), 120, 130, fields, missing)
