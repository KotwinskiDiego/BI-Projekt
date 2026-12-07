"""CLI entrypoint for Finwire ETL pipeline."""

from __future__ import annotations

import argparse
import logging
import sys

from config import ETLConfig
from etl_core import process_etl_pipeline, run_prefect_pipeline

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Finwire ETL Pipeline v2.0: Bronze -> Silver -> Gold"
    )
    parser.add_argument(
        "--config-file",
        default=".databrickscfg",
        help="Databricks configuration file",
    )
    parser.add_argument(
        "--profile",
        default="DEFAULT",
        help="Databricks profile",
    )
    parser.add_argument(
        "--warehouse-id",
        default=None,
        help="SQL warehouse ID",
    )
    parser.add_argument(
        "--catalog",
        default="main",
        help="Target catalog",
    )
    parser.add_argument(
        "--databricks-folder",
        default="BI_projekt",
        help="Target Databricks schema (folder-like namespace), default: BI_projekt",
    )
    parser.add_argument(
        "--skip-quality",
        action="store_true",
        help="Skip data quality validation",
    )
    parser.add_argument(
        "--skip-incremental",
        action="store_true",
        help="Skip incremental extraction (full reload)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Dry run mode (no actual database operations)",
    )
    parser.add_argument(
        "--runner",
        choices=("local", "prefect"),
        default="local",
        help="Execution mode: local (default) or prefect",
    )
    return parser.parse_args()


def build_config(args: argparse.Namespace) -> ETLConfig:
    config = ETLConfig()
    config.databricks_config_file = args.config_file
    config.databricks_profile = args.profile
    if args.warehouse_id:
        config.warehouse_id = args.warehouse_id
    config.lake_house.bronze_catalog = args.catalog
    config.lake_house.bronze_schema = args.databricks_folder
    config.lake_house.quarantine_schema = args.databricks_folder
    config.lake_house.silver_schema = args.databricks_folder

    if args.skip_quality:
        config.data_quality.enabled = False
    if args.skip_incremental:
        config.incremental.enabled = False

    return config


def main() -> None:
    args = parse_args()
    config = build_config(args)

    if args.dry_run:
        logger.info("🏃 DRY RUN MODE - No database operations will be performed")

    try:
        if args.runner == "prefect":
            logger.info("Running ETL with Prefect flow runtime")
            run_prefect_pipeline(config)
        else:
            logger.info("Running ETL in local mode")
            process_etl_pipeline(config)
    except RuntimeError as exc:
        if "cannot configure default credentials" in str(exc):
            logger.error("❌ Databricks credentials not configured")
            logger.info("📖 Configure Databricks credentials:")
            logger.info("   1. Create ~/.databrickscfg")
            logger.info("   2. Add: [DEFAULT]")
            logger.info("   3. Add: host = https://your-workspace.cloud.databricks.com")
            logger.info("   4. Add: token = dapi****")
            logger.info("   See: https://docs.databricks.com/en/dev-tools/auth.html")
            sys.exit(1)
        raise


if __name__ == "__main__":
    main()
