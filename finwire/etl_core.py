"""Core Finwire ETL pipeline logic."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient

from api_datasets import API_DATASETS
from api_http_client import ApiHttpClient
from config import ETLConfig
from data_quality import DataQualityValidator
from databricks_sql_executor import DatabricksSqlExecutor
from incremental import IncrementalExtractor, ErrorHandler

logger = logging.getLogger(__name__)


def quote_ident(name: str) -> str:
    return f"`{name.replace('`', '``')}`"


def quote_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    text = str(value).replace("'", "''")
    return f"'{text}'"


def dataset_table_name(dataset_id: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "_", dataset_id.lower()).strip("_")
    if not normalized:
        normalized = "dataset"
    base = f"finwire_ds_{normalized}"
    if len(base) <= 128:
        return base
    suffix = hashlib.sha1(dataset_id.encode("utf-8")).hexdigest()[:8]
    return f"{base[:120]}_{suffix}"


def sanitize_column_name(raw: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "_", raw.lower()).strip("_")
    if not normalized:
        normalized = "field"
    col = f"f_{normalized}"
    if len(col) <= 128:
        return col
    suffix = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:8]
    return f"{col[:120]}_{suffix}"


def value_to_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float, bool)):
        return str(value)
    return json.dumps(value, ensure_ascii=False)


def flatten_record_values(
    value: Any,
    path: str,
    out: dict[str, str | None],
    used_columns: set[str],
    max_depth: int = 3,
    current_depth: int = 0,
) -> None:
    if current_depth >= max_depth and isinstance(value, (list, dict)):
        column = sanitize_column_name(path if path else "value")
        if column in used_columns:
            suffix = hashlib.sha1(path.encode("utf-8")).hexdigest()[:6]
            column = f"{column[:120]}_{suffix}"
        used_columns.add(column)
        out[column] = json.dumps(value, ensure_ascii=False) if value else None
        return

    if isinstance(value, dict):
        for key, nested in value.items():
            next_path = f"{path}_{key}" if path else str(key)
            flatten_record_values(nested, next_path, out, used_columns, max_depth, current_depth + 1)
        return

    if isinstance(value, list):
        for idx, item in enumerate(value[:10]):
            next_path = f"{path}_{idx}"
            flatten_record_values(item, next_path, out, used_columns, max_depth, current_depth + 1)
        return

    column = sanitize_column_name(path if path else "value")
    if column in used_columns:
        suffix = hashlib.sha1(path.encode("utf-8")).hexdigest()[:6]
        column = f"{column[:120]}_{suffix}"
    used_columns.add(column)
    out[column] = value_to_text(value)


def record_to_columns(record: dict[str, Any]) -> dict[str, str | None]:
    columns: dict[str, str | None] = {}
    used: set[str] = set()
    for key, value in record.items():
        flatten_record_values(value, str(key), columns, used)
    return columns


def extract_public_debt_records(data: dict[str, Any]) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for key, value in data.items():
        if isinstance(value, list):
            for item in value:
                if isinstance(item, dict):
                    records.append({"_section": key, **item})
        elif isinstance(value, dict):
            records.append({"_section": key, **value})
    return records if records else [data]


def extract_snapshot_records(data: dict[str, Any]) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for section_name, section_data in data.items():
        if isinstance(section_data, dict):
            if "entries" in section_data and isinstance(section_data["entries"], list):
                for entry in section_data["entries"]:
                    if isinstance(entry, dict):
                        records.append({"_section": section_name, **entry})
            else:
                records.append({"_section": section_name, **section_data})
        elif isinstance(section_data, list):
            for idx, item in enumerate(section_data):
                if isinstance(item, dict):
                    records.append({"_section": section_name, "_index": idx, **item})
    return records if records else [data]


def extract_records_from_payload(payload: dict[str, Any], dataset_id: str) -> list[dict[str, Any]]:
    data = payload.get("data", {})

    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]

    if isinstance(data, dict):
        if "entries" in data and isinstance(data["entries"], list):
            return [item for item in data["entries"] if isinstance(item, dict)]
        if dataset_id == "snapshot":
            return extract_snapshot_records(data)
        if dataset_id == "public-debt":
            return extract_public_debt_records(data)
        return [data]

    return []


def extract_record_metadata(record: dict[str, Any]) -> dict[str, Any]:
    metadata: dict[str, Any] = {}
    if "id" in record:
        metadata["record_id"] = record["id"]
    if "code" in record:
        metadata["record_code"] = record["code"]
    if "date" in record:
        metadata["record_date"] = record["date"]
    if "period" in record:
        metadata["record_period"] = record["period"]
    if "year" in record:
        metadata["record_year"] = record["year"]
    if "quarter" in record:
        metadata["record_quarter"] = record["quarter"]
    return metadata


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
        logger.info(f"Starting warehouse {warehouse_id}...")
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
            probe_table = f"__finwire_probe_{uuid.uuid4().hex[:8]}"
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
        "Pass a writable catalog with --catalog."
    )


def get_table_columns(executor: DatabricksSqlExecutor, schema_name: str, table_name: str) -> set[str]:
    fqtn = f"{quote_ident(executor.catalog)}.{quote_ident(schema_name)}.{quote_ident(table_name)}"
    rows = executor.execute(f"DESCRIBE TABLE {fqtn}", use_context=False)
    columns: set[str] = set()
    for row in rows:
        if not row:
            continue
        col_name = row[0]
        if not col_name or col_name.startswith("#"):
            continue
        columns.add(col_name)
    return columns


def ensure_bronze_tables(executor: DatabricksSqlExecutor, config: ETLConfig) -> None:
    logger.info("Ensuring Bronze control tables exist...")

    catalog_schema = f"{quote_ident(executor.catalog)}.{quote_ident(config.lake_house.bronze_schema)}"

    executor.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_schema}.finwire_dataset_catalog (
            dataset_id STRING,
            endpoint STRING NOT NULL,
            table_name STRING NOT NULL,
            record_count BIGINT NOT NULL,
            last_pulled_at TIMESTAMP,
            created_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )

    executor.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_schema}.finwire_pull_errors (
            error_id STRING NOT NULL,
            run_id STRING NOT NULL,
            dataset_id STRING,
            endpoint STRING,
            error_type STRING,
            error_message STRING NOT NULL,
            occurred_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )

    executor.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_schema}.finwire_data_quality_results (
            check_id STRING NOT NULL,
            run_id STRING NOT NULL,
            dataset_id STRING NOT NULL,
            table_name STRING NOT NULL,
            check_name STRING NOT NULL,
            passed BOOLEAN,
            severity STRING,
            message STRING,
            details_json STRING,
            checked_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )

    dq_columns = get_table_columns(executor, config.lake_house.bronze_schema, "finwire_data_quality_results")
    if "details_json" not in dq_columns:
        dq_fqtn = f"{catalog_schema}.finwire_data_quality_results"
        executor.execute(
            f"ALTER TABLE {dq_fqtn} ADD COLUMNS ({quote_ident('details_json')} STRING)",
            use_context=False,
        )

    executor.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_schema}.finwire_incremental_state (
            dataset_id STRING NOT NULL,
            last_successful_pull TIMESTAMP,
            record_count BIGINT,
            state_updated_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def ensure_quarantine_table(executor: DatabricksSqlExecutor, config: ETLConfig) -> None:
    logger.info("Ensuring Quarantine table exists...")

    catalog_schema = f"{quote_ident(executor.catalog)}.{quote_ident(config.lake_house.quarantine_schema)}"

    executor.execute(
        f"""
        CREATE SCHEMA IF NOT EXISTS {quote_ident(executor.catalog)}.{quote_ident(config.lake_house.quarantine_schema)}
        """
    )

    executor.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_schema}.quarantine_records (
            error_id STRING NOT NULL,
            run_id STRING NOT NULL,
            dataset_id STRING,
            endpoint STRING,
            error_type STRING,
            error_message STRING NOT NULL,
            record_data STRING,
            severity STRING,
            occurred_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def ensure_dataset_table(
    executor: DatabricksSqlExecutor,
    schema_name: str,
    table_name: str,
    sample_record: dict[str, Any],
) -> set[str]:
    fqtn = f"{quote_ident(executor.catalog)}.{quote_ident(schema_name)}.{quote_ident(table_name)}"
    executor.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {fqtn} (
            record_index BIGINT,
            record_id STRING,
            record_code STRING,
            record_date STRING,
            record_period STRING,
            record_year STRING,
            record_quarter STRING,
            run_id STRING,
            pulled_at TIMESTAMP,
            dataset_id STRING,
            endpoint STRING,
            record STRING,
            response_info STRING
        ) USING DELTA
        """,
        use_context=False,
    )

    existing_columns = get_table_columns(executor, schema_name, table_name)
    dynamic_columns = set(record_to_columns(sample_record).keys())
    missing_columns = sorted(col for col in dynamic_columns if col not in existing_columns)
    if missing_columns:
        add_columns_sql = ", ".join(f"{quote_ident(col)} STRING" for col in missing_columns)
        executor.execute(f"ALTER TABLE {fqtn} ADD COLUMNS ({add_columns_sql})", use_context=False)
        existing_columns.update(missing_columns)
    return existing_columns


def insert_bronze_records(
    executor: DatabricksSqlExecutor,
    schema_name: str,
    dataset_id: str,
    table_name: str,
    endpoint: str,
    records: list[dict[str, Any]],
    response_metadata: dict[str, Any],
    run_id: str,
    pulled_at: datetime,
) -> int:
    if not records:
        return 0

    fqtn = f"{quote_ident(executor.catalog)}.{quote_ident(schema_name)}.{quote_ident(table_name)}"
    existing_columns = get_table_columns(executor, schema_name, table_name)
    inserted_count = 0
    pulled_at_text = pulled_at.strftime("%Y-%m-%d %H:%M:%S")

    for record_index, record in enumerate(records):
        flattened = record_to_columns(record)
        metadata = extract_record_metadata(record)
        all_values: dict[str, Any] = {
            "record_index": record_index,
            "run_id": run_id,
            "pulled_at": pulled_at_text,
            "dataset_id": dataset_id,
            "endpoint": endpoint,
            "record": json.dumps(record, ensure_ascii=False),
            "response_info": json.dumps(response_metadata, ensure_ascii=False),
        }
        all_values.update(metadata)
        all_values.update(flattened)

        missing_dynamic = sorted(col for col in flattened.keys() if col not in existing_columns)
        if missing_dynamic:
            add_columns_sql = ", ".join(f"{quote_ident(col)} STRING" for col in missing_dynamic)
            executor.execute(f"ALTER TABLE {fqtn} ADD COLUMNS ({add_columns_sql})", use_context=False)
            existing_columns.update(missing_dynamic)

        columns_to_insert = [col for col in all_values if col in existing_columns]
        column_sql = ", ".join(quote_ident(col) for col in columns_to_insert)
        values_sql = ", ".join(quote_literal(all_values[col]) for col in columns_to_insert)
        executor.execute(f"INSERT INTO {fqtn} ({column_sql}) VALUES ({values_sql})", use_context=False)
        inserted_count += 1

    return inserted_count


def upsert_dataset_catalog(
    executor: DatabricksSqlExecutor,
    schema_name: str,
    dataset_id: str,
    endpoint: str,
    table_name: str,
    pulled_at: datetime,
    inserted_count: int,
) -> None:
    catalog_table = (
        f"{quote_ident(executor.catalog)}.{quote_ident(schema_name)}.{quote_ident('finwire_dataset_catalog')}"
    )
    current = executor.execute(
        f"""
        SELECT COALESCE(record_count, 0)
        FROM {catalog_table}
        WHERE dataset_id = {quote_literal(dataset_id)}
        LIMIT 1
        """,
        use_context=False,
    )
    previous_count = int(current[0][0]) if current else 0
    new_count = previous_count + inserted_count
    now_text = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    pulled_at_text = pulled_at.strftime("%Y-%m-%d %H:%M:%S")

    executor.execute(
        f"DELETE FROM {catalog_table} WHERE dataset_id = {quote_literal(dataset_id)}",
        use_context=False,
    )
    executor.execute(
        f"""
        INSERT INTO {catalog_table} (dataset_id, endpoint, table_name, record_count, last_pulled_at, created_at)
        VALUES (
            {quote_literal(dataset_id)},
            {quote_literal(endpoint)},
            {quote_literal(table_name)},
            {new_count},
            {quote_literal(pulled_at_text)},
            {quote_literal(now_text)}
        )
        """,
        use_context=False,
    )


def upsert_incremental_state(
    executor: DatabricksSqlExecutor,
    schema_name: str,
    dataset_id: str,
    pulled_at: datetime,
    inserted_count: int,
) -> None:
    state_table = (
        f"{quote_ident(executor.catalog)}.{quote_ident(schema_name)}.{quote_ident('finwire_incremental_state')}"
    )
    pulled_at_text = pulled_at.strftime("%Y-%m-%d %H:%M:%S")
    updated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    executor.execute(
        f"DELETE FROM {state_table} WHERE dataset_id = {quote_literal(dataset_id)}",
        use_context=False,
    )
    executor.execute(
        f"""
        INSERT INTO {state_table} (dataset_id, last_successful_pull, record_count, state_updated_at)
        VALUES (
            {quote_literal(dataset_id)},
            {quote_literal(pulled_at_text)},
            {inserted_count},
            {quote_literal(updated_at)}
        )
        """,
        use_context=False,
    )


def build_silver_table(
    executor: DatabricksSqlExecutor,
    bronze_schema: str,
    silver_schema: str,
    bronze_table: str,
    silver_table: str,
) -> None:
    source_fqtn = f"{quote_ident(executor.catalog)}.{quote_ident(bronze_schema)}.{quote_ident(bronze_table)}"
    target_fqtn = f"{quote_ident(executor.catalog)}.{quote_ident(silver_schema)}.{quote_ident(silver_table)}"
    source_columns = sorted(get_table_columns(executor, bronze_schema, bronze_table))
    if not source_columns:
        raise RuntimeError(f"No columns found in Bronze table {bronze_table}.")
    passthrough_from_bronze_sql = ", ".join(f"b.{quote_ident(col)}" for col in source_columns)
    passthrough_from_prepared_sql = ", ".join(quote_ident(col) for col in source_columns)

    executor.execute(
        f"""
        CREATE OR REPLACE TABLE {target_fqtn} USING DELTA AS
        WITH prepared AS (
            SELECT
                {passthrough_from_bronze_sql},
                SHA2(COALESCE(b.`record`, ''), 256) AS `_business_key`,
                CURRENT_TIMESTAMP() AS `silver_loaded_at`,
                ROW_NUMBER() OVER (
                    PARTITION BY SHA2(COALESCE(b.`record`, ''), 256)
                    ORDER BY b.`pulled_at` DESC NULLS LAST, b.`record_index` DESC NULLS LAST
                ) AS `_rn`
            FROM {source_fqtn} b
        )
        SELECT
            {passthrough_from_prepared_sql},
            `_business_key`,
            `silver_loaded_at`
        FROM prepared
        WHERE `_rn` = 1
        """,
        use_context=False,
    )


def insert_data_quality_results(
    executor: DatabricksSqlExecutor,
    schema_name: str,
    run_id: str,
    dataset_id: str,
    table_name: str,
    report: Any,
) -> None:
    dq_table = (
        f"{quote_ident(executor.catalog)}.{quote_ident(schema_name)}.{quote_ident('finwire_data_quality_results')}"
    )
    for result in report.results:
        checked_at = result.checked_at.strftime("%Y-%m-%d %H:%M:%S")
        severity = result.severity.value if hasattr(result.severity, "value") else str(result.severity)
        details_json = json.dumps(result.details, ensure_ascii=False)
        executor.execute(
            f"""
            INSERT INTO {dq_table}
            (check_id, run_id, dataset_id, table_name, check_name, passed, severity, message, details_json, checked_at)
            VALUES (
                {quote_literal(str(uuid.uuid4()))},
                {quote_literal(run_id)},
                {quote_literal(dataset_id)},
                {quote_literal(table_name)},
                {quote_literal(result.check_name)},
                {quote_literal(bool(result.passed))},
                {quote_literal(severity)},
                {quote_literal(result.message)},
                {quote_literal(details_json)},
                {quote_literal(checked_at)}
            )
            """,
            use_context=False,
        )


def insert_quarantine_error(
    executor: DatabricksSqlExecutor,
    schema_name: str,
    error: Any,
) -> None:
    quarantine_table = (
        f"{quote_ident(executor.catalog)}.{quote_ident(schema_name)}.{quote_ident('quarantine_records')}"
    )
    occurred_at = error.occurred_at.strftime("%Y-%m-%d %H:%M:%S")
    record_data = json.dumps(error.record_data, ensure_ascii=False) if error.record_data is not None else None
    executor.execute(
        f"""
        INSERT INTO {quarantine_table}
        (error_id, run_id, dataset_id, endpoint, error_type, error_message, record_data, severity, occurred_at)
        VALUES (
            {quote_literal(error.error_id)},
            {quote_literal(error.run_id)},
            {quote_literal(error.dataset_id)},
            {quote_literal(error.endpoint)},
            {quote_literal(error.error_type)},
            {quote_literal(error.error_message)},
            {quote_literal(record_data)},
            {quote_literal(error.severity)},
            {quote_literal(occurred_at)}
        )
        """,
        use_context=False,
    )


def insert_pull_error(
    executor: DatabricksSqlExecutor,
    schema_name: str,
    error: Any,
) -> None:
    errors_table = (
        f"{quote_ident(executor.catalog)}.{quote_ident(schema_name)}.{quote_ident('finwire_pull_errors')}"
    )
    occurred_at = error.occurred_at.strftime("%Y-%m-%d %H:%M:%S")
    executor.execute(
        f"""
        INSERT INTO {errors_table}
        (error_id, run_id, dataset_id, endpoint, error_type, error_message, occurred_at)
        VALUES (
            {quote_literal(error.error_id)},
            {quote_literal(error.run_id)},
            {quote_literal(error.dataset_id)},
            {quote_literal(error.endpoint)},
            {quote_literal(error.error_type)},
            {quote_literal(error.error_message)},
            {quote_literal(occurred_at)}
        )
        """,
        use_context=False,
    )


def process_etl_pipeline(config: ETLConfig) -> None:
    run_id = str(uuid.uuid4())
    logger.info(f"Starting Finwire ETL pipeline - Run ID: {run_id}")

    api_client = ApiHttpClient(
        base_url=config.api_base_url,
        timeout_seconds=config.api_timeout_seconds,
        max_retries=config.api_max_retries,
    )

    config_file = resolve_databricks_config_path(config.databricks_config_file)

    client = WorkspaceClient(
        config_file=str(config_file),
        profile=config.databricks_profile,
    )

    warehouse_id = choose_warehouse_id(client, config.warehouse_id)
    ensure_warehouse_running(client, warehouse_id)

    executor = DatabricksSqlExecutor(
        client=client,
        warehouse_id=warehouse_id,
        catalog=config.lake_house.bronze_catalog,
        schema=config.lake_house.bronze_schema,
    )
    writable_catalog = resolve_writable_catalog_for_schema(
        executor,
        config.lake_house.bronze_catalog,
        config.lake_house.bronze_schema,
    )
    executor.catalog = writable_catalog
    logger.info(f"Using Databricks location: {executor.catalog}.{config.lake_house.bronze_schema}")

    validator = DataQualityValidator()
    extractor = IncrementalExtractor()
    error_handler = ErrorHandler()

    logger.info("Preparing data warehouse infrastructure...")
    executor.execute(
        f"CREATE SCHEMA IF NOT EXISTS {quote_ident(executor.catalog)}.{quote_ident(config.lake_house.bronze_schema)}"
    )
    executor.execute(
        f"CREATE SCHEMA IF NOT EXISTS {quote_ident(executor.catalog)}.{quote_ident(config.lake_house.silver_schema)}"
    )
    ensure_bronze_tables(executor, config)
    ensure_quarantine_table(executor, config)

    logger.info(f"Processing {len(API_DATASETS)} datasets...")

    for dataset in API_DATASETS:
        try:
            logger.info(f"Processing {dataset.dataset_id}...")

            payload = api_client.get_json(dataset.endpoint)
            records = extract_records_from_payload(payload, dataset.dataset_id)

            if not records:
                logger.warning(f"No records for {dataset.dataset_id}")
                continue

            if config.incremental.enabled:
                watermark = extractor.load_watermark(
                    dataset_id=dataset.dataset_id,
                    last_pull_dt=None,
                    reprocess_window_days=config.incremental.reprocess_window_days,
                )
                records, _ = extractor.filter_records_by_watermark(records, watermark)

                key_columns = config.incremental.business_key_columns.get(
                    dataset_table_name(dataset.dataset_id), []
                )
                records, dedup_count = extractor.deduplicate_records(records, key_columns)
                logger.info(f"Deduplicated {dedup_count} records for {dataset.dataset_id}")

            if config.data_quality.enabled:
                bronze_table = dataset_table_name(dataset.dataset_id)
                report = validator.validate_dataset(
                    dataset_id=dataset.dataset_id,
                    table_name=bronze_table,
                    rows=records,
                    required_columns=["record_id"],
                    min_completeness_pct=config.data_quality.min_completeness_pct,
                )
                insert_data_quality_results(
                    executor=executor,
                    schema_name=config.lake_house.bronze_schema,
                    run_id=run_id,
                    dataset_id=dataset.dataset_id,
                    table_name=bronze_table,
                    report=report,
                )

                if config.data_quality.fail_on_critical and report.critical_failures:
                    logger.error(f"Critical data quality failures for {dataset.dataset_id}")
                    for failure in report.critical_failures:
                        logger.error(f"  - {failure.message}")
                    continue

            bronze_table = dataset_table_name(dataset.dataset_id)
            ensure_dataset_table(
                executor,
                config.lake_house.bronze_schema,
                bronze_table,
                records[0],
            )
            pulled_at = datetime.now(timezone.utc)
            inserted_count = insert_bronze_records(
                executor=executor,
                schema_name=config.lake_house.bronze_schema,
                dataset_id=dataset.dataset_id,
                table_name=bronze_table,
                endpoint=dataset.endpoint,
                records=records,
                response_metadata={
                    "summary": payload.get("summary"),
                    "meta": payload.get("meta"),
                },
                run_id=run_id,
                pulled_at=pulled_at,
            )
            upsert_dataset_catalog(
                executor=executor,
                schema_name=config.lake_house.bronze_schema,
                dataset_id=dataset.dataset_id,
                endpoint=dataset.endpoint,
                table_name=bronze_table,
                pulled_at=pulled_at,
                inserted_count=inserted_count,
            )
            upsert_incremental_state(
                executor=executor,
                schema_name=config.lake_house.bronze_schema,
                dataset_id=dataset.dataset_id,
                pulled_at=pulled_at,
                inserted_count=inserted_count,
            )
            silver_table = bronze_table.replace("finwire_ds_", "finwire_slv_", 1)
            build_silver_table(
                executor=executor,
                bronze_schema=config.lake_house.bronze_schema,
                silver_schema=config.lake_house.silver_schema,
                bronze_table=bronze_table,
                silver_table=silver_table,
            )
            logger.info(
                f"Stored dataset {dataset.dataset_id}: bronze={bronze_table}, silver={silver_table}, rows={inserted_count}"
            )

            logger.info(f"Successfully processed {dataset.dataset_id}")

        except Exception as exc:
            logger.error(f"Error processing {dataset.dataset_id}: {exc}")
            error = error_handler.create_error(
                run_id=run_id,
                dataset_id=dataset.dataset_id,
                endpoint=dataset.endpoint,
                error=exc,
                severity="warning",
            )
            insert_pull_error(executor, config.lake_house.bronze_schema, error)
            insert_quarantine_error(executor, config.lake_house.quarantine_schema, error)

    logger.info(f"Finwire ETL pipeline completed - Run ID: {run_id}")


def run_prefect_pipeline(config: ETLConfig) -> None:
    try:
        from prefect import flow
    except ImportError as exc:
        raise RuntimeError(
            "Prefect is not installed. Install dependencies from finwire/requirements.txt "
            "or run with --runner local."
        ) from exc

    @flow(name="finwire-etl-main-flow")
    def _prefect_flow() -> None:
        process_etl_pipeline(config)

    _prefect_flow()
