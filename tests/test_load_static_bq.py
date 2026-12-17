import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingest"))
import load_static_bq as L  # noqa: E402


def test_parse_months():
    assert L.parse_months(None, ["202602", "202601"]) == ["202601", "202602"]
    assert L.parse_months("202602, 202601,202601", []) == ["202601", "202602"]
    with pytest.raises(ValueError):
        L.parse_months("2026-01", [])
    with pytest.raises(ValueError):
        L.parse_months("202613", [])


def test_month_arithmetic():
    assert L.next_month("202512") == "202601" and L.next_month("202601") == "202602"
    assert L.prev_month("202601") == "202512" and L.prev_month("202603") == "202602"


def test_should_load():
    ledger = {"202601": 10}
    assert not L.should_load(ledger, "202601", 10, force=False)
    assert L.should_load(ledger, "202601", 11, force=False)
    assert L.should_load(ledger, "202602", 5, force=False)
    assert L.should_load(ledger, "202601", 10, force=True)
