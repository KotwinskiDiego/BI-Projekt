from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementState

DEFAULT_API_BASE_URL = "https://public-api.finwire.pl"
DEFAULT_DATABRICKS_CONFIG_FILE = ".databrickscfg"
DEFAULT_PROFILE = "DEFAULT"
DEFAULT_CATALOG = "main"
DEFAULT_SCHEMA = "finwire"


@dataclass
class ApiDataset:
    dataset_id: str
    endpoint: str


API_DATASETS: list[ApiDataset] = [
    ApiDataset("snapshot", "/v1/snapshot"),
    ApiDataset("interest-rates", "/v1/series/interest-rate"),
    ApiDataset("cpi-monthly", "/v1/series/cpi?type=monthly&limit=600"),
    ApiDataset("cpi-yearly", "/v1/series/cpi?type=yearly"),
    ApiDataset("fx-table", "/v1/series/fx"),
    ApiDataset("public-debt", "/v1/public-debt"),
]

BASE_COLUMNS = {
    "record_index",
    "record_id",
    "record_code",
    "record_date",
    "record_period",
    "record_year",
    "record_quarter",
    "run_id",
    "pulled_at",
    "dataset_id",
    "endpoint",
    "record",
    "response_info",
}


class ApiHttpClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: int = 90,
        max_retries: int = 5,
        retry_base_delay_seconds: float = 1.5,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.retry_base_delay_seconds = retry_base_delay_seconds

    @staticmethod
    def _retry_after_seconds(exc: HTTPError) -> int | None:
        retry_after = exc.headers.get("Retry-After")
        if not retry_after:
            return None
        try:
            value = int(retry_after)
            return value if value >= 0 else None
        except ValueError:
            return None

    @staticmethod
    def _is_retryable_http(status_code: int, detail: str) -> bool:
        if status_code in {429, 500, 502, 503, 504}:
            return True
        if status_code == 403:
            body = detail.lower()
            return "error code: 1010" in body or "access denied" in body or "cloudflare" in body
        return False

    def get_json(self, endpoint: str) -> dict[str, Any]:
        if not endpoint.startswith("/"):
            endpoint = "/" + endpoint
        url = self.base_url + endpoint
        request = Request(
            url,
            headers={
                "Accept": "application/json",
                "User-Agent": "finwire-api-etl/1.0 (+python urllib databricks)",
            },
            method="GET",
        )
        raw: str | None = None

        for attempt in range(self.max_retries + 1):
            try:
                with urlopen(request, timeout=self.timeout_seconds) as response:
                    raw = response.read().decode("utf-8")
                break
            except HTTPError as exc:
                detail = exc.read().decode("utf-8", errors="replace")
                should_retry = attempt < self.max_retries and self._is_retryable_http(exc.code, detail)
                if not should_retry:
                    raise RuntimeError(f"HTTP {exc.code} for GET {endpoint}: {detail}") from exc
                retry_after = self._retry_after_seconds(exc)
                delay = retry_after if retry_after is not None else self.retry_base_delay_seconds * (
                    2**attempt
                )
                print(
                    f"Retryable HTTP {exc.code} for GET {endpoint}; "
                    f"attempt {attempt + 1}/{self.max_retries + 1}. Sleeping {delay:.1f}s."
                )
                time.sleep(delay)
            except URLError as exc:
                if attempt >= self.max_retries:
                    raise RuntimeError(f"Network error for GET {endpoint}: {exc}") from exc
                delay = self.retry_base_delay_seconds * (2**attempt)
                print(
                    f"Network error for GET {endpoint}; "
                    f"attempt {attempt + 1}/{self.max_retries + 1}. Sleeping {delay:.1f}s."
                )
                time.sleep(delay)

        if raw is None:
            raise RuntimeError(f"No response body for GET {endpoint} after retries")

        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Invalid JSON from GET {endpoint}: {raw[:500]}") from exc

        if not isinstance(payload, dict):
            raise RuntimeError(f"Unexpected response type from GET {endpoint}: {type(payload).__name__}")

        return payload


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
                    records.append({"_section": section_name, **entry})
            else:
                records.append({"_section": section_name, **section_data})
        elif isinstance(section_data, list):
            for idx, item in enumerate(section_data):
                if isinstance(item, dict):
                    records.append({"_section": section_name, "_index": idx, **item})
    return records if records else [data]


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

        data = response.result.data_array if response.result and response.result.data_array else []
        return data


def resolve_catalog_and_schema(
    executor: DatabricksSqlExecutor,
    preferred_catalog: str,
    preferred_schema: str,
) -> tuple[str, str]:
    catalog_rows = executor.execute("SHOW CATALOGS", use_context=False)
    catalogs = [row[0] for row in catalog_rows if row and row[0]]
    if not catalogs:
        raise RuntimeError("No catalogs are available for this Databricks warehouse.")

    read_only_catalogs = {"samples", "sample_data", "system"}
    catalog_candidates: list[str] = []
    for candidate in [preferred_catalog, "hive_metastore", *catalogs]:
        if candidate and candidate in catalogs and candidate not in read_only_catalogs and candidate not in catalog_candidates:
            catalog_candidates.append(candidate)
    if not catalog_candidates:
        catalog_candidates = [c for c in catalogs if c not in read_only_catalogs] or catalogs

    errors: list[str] = []

    for catalog_name in catalog_candidates:
        try:
            schema_rows = executor.execute(
                f"SHOW SCHEMAS IN {quote_ident(catalog_name)}",
                use_context=False,
            )
            schemas = [row[0] for row in schema_rows if row and row[0]]
        except RuntimeError as exc:
            errors.append(f"{catalog_name}: cannot list schemas ({exc})")
            continue

        schema_candidates: list[str] = []
        for candidate in [preferred_schema, "finwire", "default", *schemas]:
            if candidate and candidate not in schema_candidates and candidate != "information_schema":
                schema_candidates.append(candidate)

        for schema_name in schema_candidates:
            if schema_name not in schemas:
                try:
                    executor.execute(
                        f"CREATE SCHEMA IF NOT EXISTS {quote_ident(catalog_name)}.{quote_ident(schema_name)}",
                        use_context=False,
                    )
                except RuntimeError as exc:
                    errors.append(f"{catalog_name}.{schema_name}: cannot create schema ({exc})")
                    continue

            probe_table = f"__finwire_write_probe_{uuid.uuid4().hex[:8]}"
            probe_fqtn = (
                f"{quote_ident(catalog_name)}."
                f"{quote_ident(schema_name)}."
                f"{quote_ident(probe_table)}"
            )
            try:
                executor.execute(
                    f"CREATE TABLE {probe_fqtn} (id INT) USING DELTA",
                    use_context=False,
                )
                executor.execute(f"DROP TABLE {probe_fqtn}", use_context=False)
                return catalog_name, schema_name
            except RuntimeError as exc:
                errors.append(f"{catalog_name}.{schema_name}: not writable ({exc})")
                continue

    detail = "; ".join(errors[-8:]) if errors else "no writable namespace found"
    raise RuntimeError(
        "Could not find a writable Databricks catalog/schema. "
        f"Last checks: {detail}"
    )


def ensure_namespace(executor: DatabricksSqlExecutor) -> None:
    executor.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(executor.catalog)}.{quote_ident(executor.schema)}")


def ensure_control_tables(executor: DatabricksSqlExecutor) -> None:
    catalog_schema = f"{quote_ident(executor.catalog)}.{quote_ident(executor.schema)}"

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
            error_id BIGINT GENERATED ALWAYS AS IDENTITY,
            run_id STRING NOT NULL,
            dataset_id STRING,
            endpoint STRING,
            error_message STRING NOT NULL,
            occurred_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def get_table_columns(executor: DatabricksSqlExecutor, table_name: str) -> set[str]:
    fqtn = f"{quote_ident(executor.catalog)}.{quote_ident(executor.schema)}.{quote_ident(table_name)}"
    rows = executor.execute(f"DESCRIBE TABLE {fqtn}")
    columns: set[str] = set()
    for row in rows:
        if not row:
            continue
        name = row[0]
        if not name or name.startswith("#"):
            continue
        columns.add(name)
    return columns


def ensure_dataset_table(
    executor: DatabricksSqlExecutor,
    table_name: str,
    sample_record: dict[str, Any],
) -> set[str]:
    fqtn = f"{quote_ident(executor.catalog)}.{quote_ident(executor.schema)}.{quote_ident(table_name)}"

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
        """
    )

    existing_columns = get_table_columns(executor, table_name)
    dynamic_columns = set(record_to_columns(sample_record).keys())
    missing_columns = sorted(col for col in dynamic_columns if col not in existing_columns and col not in BASE_COLUMNS)

    if missing_columns:
        add_columns_sql = ", ".join(f"{quote_ident(col)} STRING" for col in missing_columns)
        executor.execute(f"ALTER TABLE {fqtn} ADD COLUMNS ({add_columns_sql})")
        existing_columns.update(missing_columns)

    return existing_columns


def insert_records(
    executor: DatabricksSqlExecutor,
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

    fqtn = f"{quote_ident(executor.catalog)}.{quote_ident(executor.schema)}.{quote_ident(table_name)}"
    existing_columns = get_table_columns(executor, table_name)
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

        dynamic_columns = set(flattened.keys())
        missing_dynamic = sorted(
            col for col in dynamic_columns if col not in existing_columns and col not in BASE_COLUMNS
        )
        if missing_dynamic:
            add_columns_sql = ", ".join(f"{quote_ident(col)} STRING" for col in missing_dynamic)
            executor.execute(f"ALTER TABLE {fqtn} ADD COLUMNS ({add_columns_sql})")
            existing_columns.update(missing_dynamic)

        columns_to_insert = [col for col in all_values if col in existing_columns]
        column_sql = ", ".join(quote_ident(col) for col in columns_to_insert)
        values_sql = ", ".join(quote_literal(all_values[col]) for col in columns_to_insert)
        executor.execute(f"INSERT INTO {fqtn} ({column_sql}) VALUES ({values_sql})")
        inserted_count += 1

    return inserted_count


def update_catalog(
    executor: DatabricksSqlExecutor,
    dataset_id: str,
    endpoint: str,
    table_name: str,
    pulled_at: datetime,
    inserted_count: int,
) -> None:
    catalog_table = f"{quote_ident(executor.catalog)}.{quote_ident(executor.schema)}.finwire_dataset_catalog"
    current = executor.execute(
        f"""
        SELECT COALESCE(record_count, 0) AS cnt
        FROM {catalog_table}
        WHERE dataset_id = {quote_literal(dataset_id)}
        LIMIT 1
        """
    )
    previous_count = int(current[0][0]) if current else 0
    new_count = previous_count + inserted_count
    now_text = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    pulled_at_text = pulled_at.strftime("%Y-%m-%d %H:%M:%S")

    executor.execute(f"DELETE FROM {catalog_table} WHERE dataset_id = {quote_literal(dataset_id)}")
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
        """
    )


def insert_pull_error(
    executor: DatabricksSqlExecutor,
    run_id: str,
    dataset_id: str | None,
    endpoint: str | None,
    message: str,
) -> None:
    errors_table = f"{quote_ident(executor.catalog)}.{quote_ident(executor.schema)}.finwire_pull_errors"
    occurred_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    executor.execute(
        f"""
        INSERT INTO {errors_table} (run_id, dataset_id, endpoint, error_message, occurred_at)
        VALUES (
            {quote_literal(run_id)},
            {quote_literal(dataset_id)},
            {quote_literal(endpoint)},
            {quote_literal(message)},
            {quote_literal(occurred_at)}
        )
        """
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
        print(f"Starting warehouse {warehouse_id}...")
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


def process_dataset(
    client: ApiHttpClient,
    executor: DatabricksSqlExecutor,
    dataset: ApiDataset,
    run_id: str,
    delay_seconds: float,
) -> None:
    print(f"Processing dataset: {dataset.dataset_id}")

    if delay_seconds > 0:
        time.sleep(delay_seconds)

    try:
        payload = client.get_json(dataset.endpoint)
    except RuntimeError as exc:
        print(f"Error fetching {dataset.dataset_id}: {exc}")
        insert_pull_error(executor, run_id, dataset.dataset_id, dataset.endpoint, str(exc))
        return

    records: list[dict[str, Any]] = []
    data = payload.get("data", {})

    if isinstance(data, list):
        records = [item for item in data if isinstance(item, dict)]
    elif isinstance(data, dict):
        if "entries" in data and isinstance(data["entries"], list):
            records = [item for item in data["entries"] if isinstance(item, dict)]
        elif dataset.dataset_id == "snapshot":
            records = extract_snapshot_records(data)
        elif dataset.dataset_id == "public-debt":
            records = extract_public_debt_records(data)
        else:
            records = [data]

    if not records:
        print(f"No records found in {dataset.dataset_id}")
        return

    table_name = dataset_table_name(dataset.dataset_id)
    pulled_at = datetime.now(timezone.utc)

    ensure_dataset_table(executor, table_name, records[0])

    record_count = insert_records(
        executor=executor,
        dataset_id=dataset.dataset_id,
        table_name=table_name,
        endpoint=dataset.endpoint,
        records=records,
        response_metadata={
            "summary": payload.get("summary"),
            "meta": payload.get("meta"),
        },
        run_id=run_id,
        pulled_at=pulled_at,
    )

    update_catalog(
        executor=executor,
        dataset_id=dataset.dataset_id,
        endpoint=dataset.endpoint,
        table_name=table_name,
        pulled_at=pulled_at,
        inserted_count=record_count,
    )

    print(f"Inserted {record_count} records from {dataset.dataset_id} into {table_name}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pull Finwire API data into Databricks SQL tables")
    parser.add_argument(
        "--config-file",
        default=DEFAULT_DATABRICKS_CONFIG_FILE,
        help=f"Path to databricks config file (default: {DEFAULT_DATABRICKS_CONFIG_FILE})",
    )
    parser.add_argument(
        "--profile",
        default=DEFAULT_PROFILE,
        help=f"Databricks auth profile name (default: {DEFAULT_PROFILE})",
    )
    parser.add_argument(
        "--warehouse-id",
        default=None,
        help="SQL warehouse ID. If omitted, first available warehouse is used.",
    )
    parser.add_argument(
        "--catalog",
        default=DEFAULT_CATALOG,
        help=f"Databricks catalog for tables (default: {DEFAULT_CATALOG})",
    )
    parser.add_argument(
        "--schema",
        default=DEFAULT_SCHEMA,
        help=f"Databricks schema for tables (default: {DEFAULT_SCHEMA})",
    )
    parser.add_argument(
        "--api-base-url",
        default=DEFAULT_API_BASE_URL,
        help=f"Finwire API base URL (default: {DEFAULT_API_BASE_URL})",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Limit number of datasets to pull (for testing)",
    )
    parser.add_argument(
        "--delay-seconds",
        type=float,
        default=0.5,
        help="Delay between API calls in seconds (default: 0.5)",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=90,
        help="HTTP request timeout in seconds (default: 90)",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=5,
        help="Max retries for failed requests (default: 5)",
    )
    parser.add_argument(
        "--retry-base-delay-seconds",
        type=float,
        default=1.5,
        help="Base exponential backoff delay in seconds (default: 1.5)",
    )
    return parser.parse_args()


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


def main() -> None:
    args = parse_args()

    config_file = resolve_databricks_config_path(args.config_file)

    client = WorkspaceClient(config_file=str(config_file), profile=args.profile)

    me = client.current_user.me()
    print(f"Connected as: {me.user_name}")

    warehouse_id = choose_warehouse_id(client, args.warehouse_id)
    ensure_warehouse_running(client, warehouse_id)
    print(f"Using warehouse: {warehouse_id}")

    executor = DatabricksSqlExecutor(
        client=client,
        warehouse_id=warehouse_id,
        catalog=args.catalog,
        schema=args.schema,
    )
    chosen_catalog, chosen_schema = resolve_catalog_and_schema(executor, args.catalog, args.schema)
    if chosen_catalog != args.catalog or chosen_schema != args.schema:
        print(
            "Requested catalog/schema not available; "
            f"using catalog={chosen_catalog}, schema={chosen_schema}."
        )
    executor.catalog = chosen_catalog
    executor.schema = chosen_schema

    ensure_namespace(executor)
    ensure_control_tables(executor)

    http_client = ApiHttpClient(
        base_url=args.api_base_url,
        timeout_seconds=args.timeout_seconds,
        max_retries=args.max_retries,
        retry_base_delay_seconds=args.retry_base_delay_seconds,
    )

    run_id = str(uuid.uuid4())
    datasets_to_process = API_DATASETS[: args.limit] if args.limit else API_DATASETS

    print(f"Run ID: {run_id}")
    print(f"Datasets to pull: {len(datasets_to_process)}")

    for dataset in datasets_to_process:
        process_dataset(http_client, executor, dataset, run_id, args.delay_seconds)

    catalog_table = f"{quote_ident(executor.catalog)}.{quote_ident(executor.schema)}.finwire_dataset_catalog"
    summary = executor.execute(
        f"""
        SELECT dataset_id, table_name, record_count, CAST(last_pulled_at AS STRING)
        FROM {catalog_table}
        ORDER BY last_pulled_at DESC
        """
    )

    print("\nPull completed.")
    print("\nDataset summary:")
    for row in summary:
        print(f"  {row[0]}: {row[2]} records in {row[1]} (pulled at {row[3]})")


if __name__ == "__main__":
    main()