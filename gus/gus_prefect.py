"""Prefect pipeline for the GUS -> Databricks workflow."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

try:
    from prefect import flow, task
except ImportError as exc:
    raise RuntimeError(
        "Prefect is not installed. Install dependencies from finwire/requirements.txt "
        "or run gus_databricks.py --runner local."
    ) from exc

try:
    from gus_databricks import parse_args, run_local_pipeline
except ModuleNotFoundError:
    from gus.gus_databricks import parse_args, run_local_pipeline


@task(name="run-gus-databricks")
def run_gus_task(options: dict[str, Any]) -> None:
    args = argparse.Namespace(**options)
    run_local_pipeline(args)


@flow(name="gus-databricks-pipeline")
def gus_databricks_flow(options: dict[str, Any]) -> None:
    run_gus_task(options)


def main() -> None:
    args = parse_args()
    gus_databricks_flow(vars(args))


if __name__ == "__main__":
    main()
