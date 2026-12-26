"""Daily marts must only insert rows for the date partitions they replace (decision D36)."""

import re
from pathlib import Path

MODELS = Path(__file__).resolve().parents[1] / "dbt" / "models"


def _sql(path):
    return re.sub(r"\{#.*?#\}", "", path.read_text(), flags=re.S)


def test_ephemeral_models_do_not_use_incremental_filters():
    """is_incremental() is always false in an ephemeral model, so the filter does nothing."""
    bad = [
        p.name
        for p in MODELS.rglob("*.sql")
        if re.search(r"materialized\s*=\s*'ephemeral'", _sql(p))
        and re.search(r"recent_local_days_filter|is_incremental", _sql(p))
    ]
    assert bad == []


def test_rebalancing_events_output_is_limited_to_rebuilt_days():
    sql = _sql(MODELS / "marts" / "core" / "fct_rebalancing_events.sql")
    final_select = sql[sql.rindex("from visits as j") :]
    assert "recent_local_days_filter('j.event_at')" in final_select
