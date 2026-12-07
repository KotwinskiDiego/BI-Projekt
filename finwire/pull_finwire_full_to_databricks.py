"""
Run full Finwire load to Databricks (non-incremental).

This script intentionally reuses the proven full-pull implementation from
pull_finwire_to_databricks.py. It is separate from finwire_etl_main.py,
which is intended for incremental pipeline execution.
"""

from __future__ import annotations

from pull_finwire_to_databricks import main as full_pull_main


if __name__ == "__main__":
    full_pull_main()

