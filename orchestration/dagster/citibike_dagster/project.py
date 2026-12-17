"""Paths and the dbt project handle. Layout is identical locally and in the Docker image:
<root>/{ingest,dbt,orchestration/dagster/citibike_dagster}."""
from __future__ import annotations

import os
from pathlib import Path

from dagster_dbt import DbtProject

ROOT = Path(__file__).resolve().parents[3]
INGEST_DIR = ROOT / "ingest"
DBT_DIR = ROOT / "dbt"

dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)


def ensure_manifest() -> None:
    """`dbt parse` when the manifest is missing or older than any model/macro/yml file.

    Parsing needs no warehouse connection. In the image the manifest is built ahead of time,
    so this is a no-op there.
    """
    manifest = dbt_project.manifest_path
    watched = [p for d in ("models", "macros", "snapshots", "seeds", "tests")
               for p in (DBT_DIR / d).rglob("*") if p.is_file()]
    watched.append(DBT_DIR / "dbt_project.yml")
    if manifest.exists() and all(p.stat().st_mtime <= manifest.stat().st_mtime for p in watched):
        return
    os.environ.setdefault("DBT_TARGET", "dev")
    from dbt.cli.main import dbtRunner
    res = dbtRunner().invoke(["parse", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR), "-q"])
    if not res.success:
        raise RuntimeError(f"dbt parse failed: {res.exception or res.result}")
