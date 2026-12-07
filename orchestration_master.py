"""Master Prefect pipeline running Finwire and GUS ETL pipelines."""

from __future__ import annotations

import argparse
import shlex
import subprocess
import sys
from pathlib import Path

from finwire.prefect_compat import flow, task, prefect_get_logger

logger = prefect_get_logger(__name__)


def _build_command(script_path: Path, extra_args: str | None) -> list[str]:
    cmd = [sys.executable, str(script_path)]
    if extra_args:
        cmd.extend(shlex.split(extra_args))
    return cmd


@task(name="run-finwire-pipeline")
def run_finwire_pipeline(repo_root: str, finwire_args: str | None) -> None:
    script_path = Path(repo_root) / "finwire" / "finwire_etl_main.py"
    cmd = _build_command(script_path, finwire_args)
    logger.info("Running Finwire pipeline: %s", " ".join(cmd))
    subprocess.run(cmd, check=True, cwd=repo_root)


@task(name="run-gus-pipeline")
def run_gus_pipeline(repo_root: str, gus_args: str | None) -> None:
    script_path = Path(repo_root) / "gus" / "gus_prefect.py"
    cmd = _build_command(script_path, gus_args)
    logger.info("Running GUS pipeline: %s", " ".join(cmd))
    subprocess.run(cmd, check=True, cwd=repo_root)


@flow(name="master-finwire-gus-pipeline")
def master_finwire_gus_flow(
    repo_root: str,
    run_finwire: bool = True,
    run_gus: bool = True,
    finwire_args: str | None = None,
    gus_args: str | None = None,
) -> None:
    if not run_finwire and not run_gus:
        raise ValueError("Nothing to run: both --skip-finwire and --skip-gus are set.")

    if run_finwire:
        run_finwire_pipeline(repo_root, finwire_args)
    if run_gus:
        run_gus_pipeline(repo_root, gus_args)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Master pipeline for Finwire + GUS")
    parser.add_argument("--repo-root", default=str(Path(__file__).resolve().parent))
    parser.add_argument("--skip-finwire", action="store_true")
    parser.add_argument("--skip-gus", action="store_true")
    parser.add_argument(
        "--finwire-args",
        default="--runner local",
        help='Extra CLI args for finwire_etl_main.py, e.g. "--runner local --skip-quality"',
    )
    parser.add_argument(
        "--gus-args",
        default="--source files",
        help='Extra CLI args for gus_prefect.py, e.g. "--source api --stage fetch"',
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    master_finwire_gus_flow(
        repo_root=args.repo_root,
        run_finwire=not args.skip_finwire,
        run_gus=not args.skip_gus,
        finwire_args=args.finwire_args,
        gus_args=args.gus_args,
    )


if __name__ == "__main__":
    main()
