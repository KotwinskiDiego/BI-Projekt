"""
Build Silver-layer Finwire tables in Databricks from Bronze finwire_ds_* tables.

The script does not modify Bronze tables. It creates new Silver tables:
finwire_slv_<dataset>.
"""

from __future__ import annotations

import argparse
import re
import time
import uuid
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementState

DEFAULT_DATABRICKS_CONFIG_FILE = ".databrickscfg"
DEFAULT_PROFILE = "DEFAULT"
DEFAULT_CATALOG = "main"
DEFAULT_SOURCE_SCHEMA = "finwire"
DEFAULT_TARGET_SCHEMA = "finwire"
DEFAULT_BRONZE_PREFIX = "finwire_ds_"
DEFAULT_SILVER_PREFIX = "finwire_slv_"


def quote_ident(name: str) -> str:
    return f"`{name.replace('`', '``')}`"


def resolve_databricks_config_path(config_file_arg: str) -> Path:
    raw = Path(config_file_arg).expanduser()
    candidates: list[Path] = []
    if raw.is_absolute():
        candidates.append(raw)
    else:
        candidates.append(Path.cwd() / raw)
        candidates.append(Path(__file__).resolve().parent / raw)

    home_default = Path.home() / ".databrickscfg"
    if home_default not in candidates:
        candidates.append(home_default)

    for candidate in candidates:
        if candidate.exists() and candidate.is_file():
            return candidate.resolve()

    attempted = ", ".join(str(p) for p in candidates)
    raise RuntimeError(
        "Databricks config file not found. "
        f"Tried: {attempted}. "
        "Pass --config-file with an explicit path."
    )


class DatabricksSqlExecutor:
    def __init__(self, client: WorkspaceClient, warehouse_id: str, catalog: str, schema: str) -> None:
        self.client = client
        self.warehouse_id = warehouse_id
        self.catalog = catalog
        self.schema = schema

    def execute(
        self,
        statement: str,
        *,
        use_context: bool = True,
        catalog: str | None = None,
        schema: str | None = None,
    ) -> list[list[str]]:
        catalog_name = (catalog if catalog is not None else self.catalog) if use_context else None
        schema_name = (schema if schema is not None else self.schema) if use_context else None

        response = self.client.statement_execution.execute_statement(
            statement=statement,
            warehouse_id=self.warehouse_id,
            catalog=catalog_name,
            schema=schema_name,
            wait_timeout="30s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
        )

        while (
            response.status is not None
            and response.status.state in {StatementState.PENDING, StatementState.RUNNING}
        ):
            if not response.statement_id:
                raise RuntimeError("Databricks did not return statement_id for running statement.")
            time.sleep(1.0)
            response = self.client.statement_execution.get_statement(response.statement_id)

        state = response.status.state if response.status else None
        if state != StatementState.SUCCEEDED:
            error_message = "unknown Databricks SQL error"
            if response.status and response.status.error and response.status.error.message:
                error_message = response.status.error.message
            raise RuntimeError(f"Databricks SQL failed ({state}): {error_message}")

        return response.result.data_array if response.result and response.result.data_array else []


def choose_warehouse_id(client: WorkspaceClient, preferred_warehouse_id: str | None) -> str:
    if preferred_warehouse_id:
        return preferred_warehouse_id

    warehouses = [w for w in client.warehouses.list() if w.id]
    if not warehouses:
        raise RuntimeError("No SQL warehouses available in Databricks workspace.")

    for state_name in ("RUNNING", "STARTING", "STOPPED"):
        for wh in warehouses:
            if wh.state and wh.state.value == state_name:
                return wh.id  # type: ignore[return-value]

    return warehouses[0].id  # type: ignore[return-value]


def ensure_warehouse_running(client: WorkspaceClient, warehouse_id: str, timeout_seconds: int = 600) -> None:
    warehouse = client.warehouses.get(warehouse_id)
    if not warehouse.state:
        raise RuntimeError(f"Warehouse {warehouse_id} has unknown state.")

    if warehouse.state.value == "RUNNING":
        return

    if warehouse.state.value == "STOPPED":
        client.warehouses.start(warehouse_id)

    started_at = time.time()
    while True:
        current = client.warehouses.get(warehouse_id)
        state = current.state.value if current.state else "UNKNOWN"
        if state == "RUNNING":
            return
        if state in {"DELETED", "DELETING"}:
            raise RuntimeError(f"Warehouse {warehouse_id} entered non-runnable state: {state}")
        if time.time() - started_at > timeout_seconds:
            raise RuntimeError(
                f"Warehouse {warehouse_id} did not become RUNNING within {timeout_seconds} seconds."
            )
        time.sleep(5)


def list_catalogs(executor: DatabricksSqlExecutor) -> list[str]:
    rows = executor.execute("SHOW CATALOGS", use_context=False)
    return [row[0] for row in rows if row and row[0]]


def resolve_writable_catalog_for_schema(
    executor: DatabricksSqlExecutor,
    preferred_catalog: str,
    schema_name: str,
) -> str:
    catalogs = list_catalogs(executor)
    if not catalogs:
        raise RuntimeError("No catalogs are available for this Databricks warehouse.")

    read_only_catalogs = {"samples", "sample_data", "system"}
    candidates: list[str] = []
    for c in [preferred_catalog, "hive_metastore", *catalogs]:
        if c and c in catalogs and c not in read_only_catalogs and c not in candidates:
            candidates.append(c)
    if not candidates:
        candidates = [c for c in catalogs if c not in read_only_catalogs] or catalogs

    for catalog_name in candidates:
        try:
            executor.execute(
                f"CREATE SCHEMA IF NOT EXISTS {quote_ident(catalog_name)}.{quote_ident(schema_name)}",
                use_context=False,
            )
            probe_table = f"__finwire_slv_probe_{uuid.uuid4().hex[:8]}"
            probe_fqtn = (
                f"{quote_ident(catalog_name)}."
                f"{quote_ident(schema_name)}."
                f"{quote_ident(probe_table)}"
            )
            executor.execute(f"CREATE TABLE {probe_fqtn} (id INT) USING DELTA", use_context=False)
            executor.execute(f"DROP TABLE {probe_fqtn}", use_context=False)
            return catalog_name
        except RuntimeError:
            continue

    raise RuntimeError(
        f"Could not find a writable catalog for schema '{schema_name}'. "
        "Try --catalog with a writable catalog."
    )


def list_tables(
    executor: DatabricksSqlExecutor,
    catalog: str,
    schema: str,
    prefix: str,
) -> list[str]:
    rows = executor.execute(
        f"SHOW TABLES IN {quote_ident(catalog)}.{quote_ident(schema)}",
        use_context=False,
    )
    tables: list[str] = []
    for row in rows:
        for value in row:
            if isinstance(value, str) and value.startswith(prefix):
                tables.append(value)
                break
    return sorted(set(tables))


def describe_columns(
    executor: DatabricksSqlExecutor,
    catalog: str,
    schema: str,
    table_name: str,
) -> list[str]:
    fqtn = f"{quote_ident(catalog)}.{quote_ident(schema)}.{quote_ident(table_name)}"
    rows = executor.execute(f"DESCRIBE TABLE {fqtn}", use_context=False)
    columns: list[str] = []
    for row in rows:
        if not row:
            continue
        col_name = row[0]
        if not col_name or col_name.startswith("#"):
            continue
        columns.append(col_name)
    return columns


def build_silver_query(
    source_fqtn: str,
    source_columns: list[str],
) -> str:
    passthrough_columns = [col for col in source_columns if col not in {"record", "response_info"}]
    projections = [f"b.{quote_ident(col)}" for col in passthrough_columns]

    typed_columns: list[str] = []
    for col in passthrough_columns:
        if not col.startswith("f_"):
            continue
        if len(col) > 110:
            continue
        num_col = f"{col}__num"
        ts_col = f"{col}__ts"
        projections.append(
            f"TRY_CAST(NULLIF(TRIM(b.{quote_ident(col)}), '') AS DOUBLE) AS {quote_ident(num_col)}"
        )
        projections.append(
            f"TRY_CAST(NULLIF(TRIM(b.{quote_ident(col)}), '') AS TIMESTAMP) AS {quote_ident(ts_col)}"
        )
        typed_columns.extend([num_col, ts_col])

    projections.extend(
        [
            "TRY_CAST(b.`record_index` AS BIGINT) AS `_record_index_bigint`",
            "TRY_CAST(b.`record_year` AS INT) AS `_record_year_int`",
            "TRY_CAST(b.`pulled_at` AS TIMESTAMP) AS `_pulled_at_ts`",
            "TRY_CAST(b.`record_date` AS DATE) AS `_record_date_dt`",
            "FROM_JSON(b.`record`, 'MAP<STRING,STRING>') AS `record_map`",
            "FROM_JSON(b.`response_info`, 'MAP<STRING,STRING>') AS `response_info_map`",
            (
                "SHA2(CONCAT_WS('||', "
                "COALESCE(b.`dataset_id`, ''), "
                "COALESCE(b.`record_id`, ''), "
                "COALESCE(b.`record_code`, ''), "
                "COALESCE(b.`record_date`, ''), "
                "COALESCE(b.`record_period`, ''), "
                "COALESCE(CAST(b.`record_index` AS STRING), '')"
                "), 256) AS `_business_key`"
            ),
            "CURRENT_TIMESTAMP() AS `silver_loaded_at`",
        ]
    )
    projection_sql = ",\n            ".join(projections)

    silver_columns = [quote_ident(col) for col in passthrough_columns]
    silver_columns.extend(quote_ident(col) for col in typed_columns)
    silver_columns.extend(
        [
            quote_ident("_record_index_bigint"),
            quote_ident("_record_year_int"),
            quote_ident("_pulled_at_ts"),
            quote_ident("_record_date_dt"),
            quote_ident("record_map"),
            quote_ident("response_info_map"),
            quote_ident("_business_key"),
            quote_ident("silver_loaded_at"),
        ]
    )
    final_cols_sql = ", ".join(silver_columns)

    return f"""
        WITH prepared AS (
            SELECT
            {projection_sql}
            FROM {source_fqtn} b
        ),
        deduped AS (
            SELECT
                {final_cols_sql},
                ROW_NUMBER() OVER (
                    PARTITION BY `_business_key`
                    ORDER BY `_pulled_at_ts` DESC NULLS LAST, `_record_index_bigint` DESC NULLS LAST
                ) AS `_rn`
            FROM prepared
        )
        SELECT {final_cols_sql}
        FROM deduped
        WHERE `_rn` = 1
    """


def sanitize_suffix_from_bronze(table_name: str, bronze_prefix: str) -> str:
    suffix = table_name[len(bronze_prefix) :] if table_name.startswith(bronze_prefix) else table_name
    suffix = re.sub(r"[^a-z0-9_]+", "_", suffix.lower()).strip("_")
    return suffix or "dataset"


def rebuild_silver_tables(
    executor: DatabricksSqlExecutor,
    catalog: str,
    source_schema: str,
    target_schema: str,
    bronze_prefix: str,
    silver_prefix: str,
    clear_existing_silver: bool,
    limit: int | None,
) -> None:
    bronze_tables = list_tables(executor, catalog, source_schema, bronze_prefix)
    if limit is not None:
        bronze_tables = bronze_tables[:limit]
    if not bronze_tables:
        raise RuntimeError(
            f"No Bronze tables found in {catalog}.{source_schema} with prefix '{bronze_prefix}'."
        )

    if clear_existing_silver:
        silver_tables = list_tables(executor, catalog, target_schema, silver_prefix)
        for slv_table in silver_tables:
            slv_fqtn = f"{quote_ident(catalog)}.{quote_ident(target_schema)}.{quote_ident(slv_table)}"
            executor.execute(f"DROP TABLE IF EXISTS {slv_fqtn}", use_context=False)
            print(f"Dropped existing Silver table: {slv_table}")

    for bronze_table in bronze_tables:
        suffix = sanitize_suffix_from_bronze(bronze_table, bronze_prefix)
        silver_table = f"{silver_prefix}{suffix}"
        source_fqtn = f"{quote_ident(catalog)}.{quote_ident(source_schema)}.{quote_ident(bronze_table)}"
        target_fqtn = f"{quote_ident(catalog)}.{quote_ident(target_schema)}.{quote_ident(silver_table)}"

        source_columns = describe_columns(executor, catalog, source_schema, bronze_table)
        if not source_columns:
            print(f"Skipping {bronze_table}: no columns found.")
            continue

        query = build_silver_query(source_fqtn, source_columns)
        executor.execute(f"CREATE OR REPLACE TABLE {target_fqtn} USING DELTA AS {query}", use_context=False)
        print(f"Built Silver table: {silver_table} from {bronze_table}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Clear and rebuild Finwire Silver tables in Databricks from Bronze tables."
    )
    parser.add_argument("--config-file", default=DEFAULT_DATABRICKS_CONFIG_FILE)
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    parser.add_argument("--warehouse-id", default=None)
    parser.add_argument("--catalog", default=DEFAULT_CATALOG)
    parser.add_argument("--source-schema", default=DEFAULT_SOURCE_SCHEMA)
    parser.add_argument("--target-schema", default=DEFAULT_TARGET_SCHEMA)
    parser.add_argument("--bronze-prefix", default=DEFAULT_BRONZE_PREFIX)
    parser.add_argument("--silver-prefix", default=DEFAULT_SILVER_PREFIX)
    parser.add_argument(
        "--clear-existing-silver",
        dest="clear_existing_silver",
        action="store_true",
        default=True,
        help="Drop existing Silver tables before rebuild (default: true).",
    )
    parser.add_argument(
        "--no-clear-existing-silver",
        dest="clear_existing_silver",
        action="store_false",
        help="Do not drop existing Silver tables before rebuild.",
    )
    parser.add_argument("--limit", type=int, default=None)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config_file = resolve_databricks_config_path(args.config_file)

    client = WorkspaceClient(config_file=str(config_file), profile=args.profile)
    warehouse_id = choose_warehouse_id(client, args.warehouse_id)
    ensure_warehouse_running(client, warehouse_id)

    executor = DatabricksSqlExecutor(
        client=client,
        warehouse_id=warehouse_id,
        catalog=args.catalog,
        schema=args.target_schema,
    )

    catalog = resolve_writable_catalog_for_schema(executor, args.catalog, args.target_schema)
    print(f"Using warehouse={warehouse_id}, catalog={catalog}, target_schema={args.target_schema}")

    executor.execute(
        f"CREATE SCHEMA IF NOT EXISTS {quote_ident(catalog)}.{quote_ident(args.target_schema)}",
        use_context=False,
    )

    rebuild_silver_tables(
        executor=executor,
        catalog=catalog,
        source_schema=args.source_schema,
        target_schema=args.target_schema,
        bronze_prefix=args.bronze_prefix,
        silver_prefix=args.silver_prefix,
        clear_existing_silver=args.clear_existing_silver,
        limit=args.limit,
    )

    print("Silver transformation completed.")


if __name__ == "__main__":
    main()
