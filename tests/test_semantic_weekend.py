"""The weekend flag in the semantic layer means Saturday and Sunday on both warehouses.

BigQuery numbers Sunday 1 and Saturday 7; DuckDB numbers them 0 and 6. With (1, 7) everywhere the flag meant
"Monday" on DuckDB. The ask-citibike evaluation found it.
"""
from pathlib import Path
from types import SimpleNamespace

import duckdb
import yaml
from jinja2 import Template

MODELS = Path(__file__).resolve().parent.parent / "dbt/models/semantic/_semantic_models.yml"


def _weekend_exprs(warehouse: str) -> list[str]:
    models = yaml.safe_load(MODELS.read_text())["semantic_models"]
    exprs = [d["expr"] for m in models for d in m.get("dimensions", []) if d["name"] == "is_weekend"]
    return [Template(e).render(target=SimpleNamespace(type=warehouse)) for e in exprs]


def test_weekend_on_duckdb():
    exprs = _weekend_exprs("duckdb")
    assert len(exprs) == 2      # hourly availability and trips
    for expr in exprs:
        rows = duckdb.sql(f"""
            select isodow(d) >= 6, {expr}
            from (select d, d as service_date, d as start_date_local
                  from (select unnest(generate_series(date \x272026-01-01\x27, date \x272026-12-31\x27, interval 1 day))::date as d))
        """).fetchall()
        assert len(rows) == 365 and all(want == got for want, got in rows)


def test_weekend_on_bigquery():
    assert all(e.endswith("in (1, 7)") for e in _weekend_exprs("bigquery"))
