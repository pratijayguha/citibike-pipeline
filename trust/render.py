"""SQL for a metric, written by MetricFlow from dbt's semantic manifest. Rendering only: nothing here runs a query."""
import logging
import threading
from pathlib import Path

from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.protocols.sql_client import SqlEngine
from metricflow.sql.render.duckdb_renderer import DuckDbSqlPlanRenderer
from metricflow_semantics.model.dbt_manifest_parser import parse_manifest_from_dbt_generated_manifest
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup

for name in ("metricflow", "metricflow_semantics"):
    logging.getLogger(name).setLevel(logging.WARNING)
LOCK = threading.RLock()      # MetricFlow numbers its generated ids with a process-wide counter


class _RenderOnly:
    """The part of MetricFlow's SqlClient that rendering needs."""
    sql_engine_type = SqlEngine.DUCKDB
    sql_plan_renderer = DuckDbSqlPlanRenderer()


def engine(semantic_manifest: Path) -> MetricFlowEngine:
    manifest = parse_manifest_from_dbt_generated_manifest(Path(semantic_manifest).read_text())
    return MetricFlowEngine(SemanticManifestLookup(manifest), _RenderOnly())


def sql(mf: MetricFlowEngine, metric: str | list[str], group_by=(), where=()) -> str:
    request = {"metric_names": [metric] if isinstance(metric, str) else metric}
    if group_by:
        request["group_by_names"] = list(group_by)
    if where:
        request["where_constraints"] = list(where)
    with LOCK:
        return mf.explain(MetricFlowQueryRequest.create(**request)).sql_statement.sql
