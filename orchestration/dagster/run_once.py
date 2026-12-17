#!/usr/bin/env python
"""One-shot run for the hourly Railway cron (decision D8): load -> dbt build -> checks, then exit.

    DBT_TARGET=dev DBT_DEV_DATASET=dbt_dev python orchestration/dagster/run_once.py --job hourly|daily|full|auto
"""
import argparse
import logging
import os
import stat
import sys
import tempfile
from pathlib import Path


def _setup_credentials() -> None:
    """Railway passes the key as GCP_SA_JSON; write it to a 0600 temp file before google libs load."""
    if os.environ.get("GCP_SA_JSON") and not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        fd, path = tempfile.mkstemp(prefix="gcp-sa-", suffix=".json")
        with os.fdopen(fd, "w") as f:
            f.write(os.environ["GCP_SA_JSON"])
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = path


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--job", choices=["auto", "hourly", "daily", "full"], default="auto")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    _setup_credentials()
    sys.path.insert(0, str(Path(__file__).resolve().parent))

    from dagster import AssetCheckSeverity, DagsterInstance
    from citibike_dagster.definitions import defs, pick_job_name

    name = pick_job_name() if args.job == "auto" else f"{args.job}_job"
    print(f"running {name} (target={os.environ.get('DBT_TARGET', 'dev')})", flush=True)
    result = defs.resolve_job_def(name).execute_in_process(
        instance=DagsterInstance.ephemeral(), raise_on_error=False)

    bad = [e for e in result.get_asset_check_evaluations()
           if not e.passed and e.severity == AssetCheckSeverity.ERROR]
    for e in result.get_asset_check_evaluations():
        print(f"check {e.check_name} on {e.asset_key.to_user_string()}: "
              f"{'ok' if e.passed else 'FAILED'} ({e.severity.value})", flush=True)
    if not result.success:
        print("run FAILED", file=sys.stderr)
        return 1
    if bad:
        print(f"{len(bad)} error-severity check(s) failed", file=sys.stderr)
        return 1
    print("run succeeded", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
