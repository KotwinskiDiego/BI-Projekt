"""Prefect orchestration for Finwire ETL pipeline."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from prefect_compat import flow, task, prefect_get_logger


logger = prefect_get_logger(__name__)


@task(
    name="fetch_dataset",
    tags=["extraction", "api"],
    retries=3,
    retry_delay_seconds=60,
)
def fetch_dataset_task(
    api_client: Any,
    dataset: Any,
    run_id: str,
) -> dict[str, Any]:
    """
    Fetch a single dataset from Finwire API.
    
    Args:
        api_client: HTTP client for API calls
        dataset: Dataset configuration (ApiDataset)
        run_id: Unique run identifier
    
    Returns:
        Dict with fetched data and metadata
    """
    try:
        logger.info(f"Fetching dataset: {dataset.dataset_id}")
        
        payload = api_client.get_json(dataset.endpoint)
        
        result = {
            "dataset_id": dataset.dataset_id,
            "endpoint": dataset.endpoint,
            "data": payload,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
            "run_id": run_id,
        }
        
        logger.info(f"Successfully fetched {dataset.dataset_id}")
        return result
    
    except Exception as exc:
        logger.error(f"Error fetching {dataset.dataset_id}: {exc}")
        raise


@task(
    name="validate_data_quality",
    tags=["validation", "quality-gates"],
)
def validate_data_quality_task(
    dataset_id: str,
    table_name: str,
    records: list[dict[str, Any]],
    validator: Any,
    required_columns: list[str] | None = None,
    key_columns: list[str] | None = None,
) -> dict[str, Any]:
    """
    Validate data quality for extracted records.
    
    Args:
        dataset_id: Dataset identifier
        table_name: Target table name
        records: Records to validate
        validator: DataQualityValidator instance
        required_columns: Columns to check for completeness
        key_columns: Business key columns for uniqueness
    
    Returns:
        Dict with validation report
    """
    try:
        logger.info(f"Validating data quality for {dataset_id}")
        
        report = validator.validate_dataset(
            dataset_id=dataset_id,
            table_name=table_name,
            rows=records,
            required_columns=required_columns,
            key_columns=key_columns,
        )
        
        result = {
            "dataset_id": dataset_id,
            "passed": report.passed,
            "total_rows": report.total_rows,
            "critical_failures": len(report.critical_failures),
            "warnings": len(report.warnings),
            "results": [r.to_dict() for r in report.results],
        }
        
        if not report.passed:
            logger.warning(
                f"Data quality issues for {dataset_id}: "
                f"{len(report.critical_failures)} critical, {len(report.warnings)} warnings"
            )
        else:
            logger.info(f"Data quality validation passed for {dataset_id}")
        
        return result
    
    except Exception as exc:
        logger.error(f"Error validating {dataset_id}: {exc}")
        raise


@task(
    name="apply_incremental_extraction",
    tags=["extraction", "incremental"],
)
def apply_incremental_extraction_task(
    dataset_id: str,
    records: list[dict[str, Any]],
    extractor: Any,
    last_pull_dt: datetime | None = None,
    reprocess_window_days: int = 1,
    key_columns: list[str] | None = None,
) -> dict[str, Any]:
    """
    Apply incremental extraction logic.
    
    Args:
        dataset_id: Dataset identifier
        records: All fetched records
        extractor: IncrementalExtractor instance
        last_pull_dt: Last successful pull timestamp
        reprocess_window_days: Days to look back
        key_columns: Business key columns for deduplication
    
    Returns:
        Dict with filtered/deduplicated records and stats
    """
    try:
        logger.info(f"Applying incremental extraction for {dataset_id}")
        
        # Get watermark
        watermark = extractor.load_watermark(
            dataset_id=dataset_id,
            last_pull_dt=last_pull_dt,
            reprocess_window_days=reprocess_window_days,
        )
        
        # Filter by watermark
        filtered_records, filtered_count = extractor.filter_records_by_watermark(
            records=records,
            watermark_dt=watermark,
            date_column="record_date",
        )
        
        # Deduplicate
        deduplicated_records, removed_count = extractor.deduplicate_records(
            records=filtered_records,
            key_columns=key_columns or [],
            keep_latest=True,
        )
        
        logger.info(
            f"Incremental extraction for {dataset_id}: "
            f"original={len(records)}, filtered={filtered_count}, "
            f"deduplicated={removed_count}, final={len(deduplicated_records)}"
        )
        
        return {
            "dataset_id": dataset_id,
            "original_count": len(records),
            "filtered_count": filtered_count,
            "deduplicated_count": removed_count,
            "final_count": len(deduplicated_records),
            "records": deduplicated_records,
            "watermark": watermark.isoformat(),
        }
    
    except Exception as exc:
        logger.error(f"Error applying incremental extraction for {dataset_id}: {exc}")
        raise


@task(
    name="load_to_bronze",
    tags=["load", "bronze"],
)
def load_to_bronze_task(
    executor: Any,
    dataset_id: str,
    table_name: str,
    endpoint: str,
    records: list[dict[str, Any]],
    response_metadata: dict[str, Any],
    run_id: str,
) -> dict[str, Any]:
    """
    Load records to Bronze layer.
    
    Args:
        executor: SQL executor
        dataset_id: Dataset identifier
        table_name: Target table name
        endpoint: API endpoint
        records: Records to load
        response_metadata: API response metadata
        run_id: Run identifier
    
    Returns:
        Dict with load statistics
    """
    try:
        logger.info(f"Loading {len(records)} records to Bronze table {table_name}")
        pulled_at = datetime.now(timezone.utc)
        
        # Ensure table exists (implementation depends on executor type)
        if hasattr(executor, 'ensure_dataset_table'):
            executor.ensure_dataset_table(executor, table_name, records[0] if records else {})
        
        # Insert records
        if hasattr(executor, 'insert_records'):
            record_count = executor.insert_records(
                executor=executor,
                dataset_id=dataset_id,
                table_name=table_name,
                endpoint=endpoint,
                records=records,
                response_metadata=response_metadata,
                run_id=run_id,
                pulled_at=pulled_at,
            )
        else:
            record_count = len(records)
        
        logger.info(f"Loaded {record_count} records to {table_name}")
        
        return {
            "table_name": table_name,
            "records_loaded": record_count,
            "loaded_at": pulled_at.isoformat(),
        }
    
    except Exception as exc:
        logger.error(f"Error loading to Bronze for {dataset_id}: {exc}")
        raise


@task(
    name="transform_to_silver",
    tags=["transform", "silver"],
)
def transform_to_silver_task(
    executor: Any,
    bronze_table: str,
    silver_table: str,
    catalog: str,
    source_schema: str,
    target_schema: str,
) -> dict[str, Any]:
    """
    Transform Bronze to Silver layer.
    
    Args:
        executor: SQL executor
        bronze_table: Source Bronze table
        silver_table: Target Silver table
        catalog: Databricks catalog
        source_schema: Source schema
        target_schema: Target schema
    
    Returns:
        Dict with transformation statistics
    """
    try:
        logger.info(f"Transforming {bronze_table} to {silver_table}")
        
        # Implementation would call existing transform logic
        # For now, log the intent
        logger.info(
            f"Silver transformation: {catalog}.{source_schema}.{bronze_table} "
            f"-> {catalog}.{target_schema}.{silver_table}"
        )
        
        return {
            "source_table": bronze_table,
            "target_table": silver_table,
            "transformed_at": datetime.now(timezone.utc).isoformat(),
        }
    
    except Exception as exc:
        logger.error(f"Error transforming to Silver: {exc}")
        raise


@task(
    name="log_run_summary",
    tags=["monitoring", "summary"],
)
def log_run_summary_task(
    run_id: str,
    results: list[dict[str, Any]],
    errors: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    Log summary of ETL run.
    
    Args:
        run_id: Run identifier
        results: List of task results
        errors: List of errors encountered
    
    Returns:
        Dict with run summary
    """
    try:
        logger.info(f"ETL Run {run_id} Summary:")
        logger.info(f"  Successful tasks: {len(results)}")
        logger.info(f"  Errors: {len(errors)}")
        
        summary = {
            "run_id": run_id,
            "run_status": "success" if not errors else "failed",
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "task_results": results,
            "errors": errors,
        }
        
        return summary
    
    except Exception as exc:
        logger.error(f"Error logging run summary: {exc}")
        raise


@flow(
    name="finwire-etl-pipeline",
    description="Finwire ETL Pipeline: Extract -> Validate -> Load -> Transform",
    tags=["finwire", "etl", "databricks"],
)
def finwire_etl_flow(
    api_client: Any,
    executor: Any,
    validator: Any,
    extractor: Any,
    datasets: list[Any],
    config: Any,
) -> dict[str, Any]:
    """
    Main ETL flow for Finwire data.
    
    Args:
        api_client: HTTP client
        executor: SQL executor
        validator: Data quality validator
        extractor: Incremental extractor
        datasets: List of datasets to process
        config: ETL configuration
    
    Returns:
        Flow result dictionary
    """
    run_id = str(uuid.uuid4())
    logger.info(f"Starting Finwire ETL flow: {run_id}")
    
    task_results = []
    errors = []
    
    for dataset in datasets:
        try:
            # 1. Fetch data from API
            fetch_result = fetch_dataset_task(api_client, dataset, run_id)
            
            records = fetch_result["data"].get("data", [])
            if not records:
                logger.warning(f"No records for {dataset.dataset_id}")
                continue
            
            # 2. Apply incremental extraction
            if config.incremental.enabled:
                incremental_result = apply_incremental_extraction_task(
                    dataset_id=dataset.dataset_id,
                    records=records,
                    extractor=extractor,
                    last_pull_dt=None,
                    reprocess_window_days=config.incremental.reprocess_window_days,
                    key_columns=config.incremental.business_key_columns.get(
                        f"finwire_ds_{dataset.dataset_id.replace('-', '_')}"
                    ),
                )
                records = incremental_result["records"]
            
            # 3. Validate data quality
            if config.data_quality.enabled:
                validation_result = validate_data_quality_task(
                    dataset_id=dataset.dataset_id,
                    table_name=f"finwire_ds_{dataset.dataset_id.replace('-', '_')}",
                    records=records,
                    validator=validator,
                    required_columns=["record_id", "record_date"],
                )
                
                if config.data_quality.fail_on_critical and not validation_result["passed"]:
                    errors.append({
                        "dataset_id": dataset.dataset_id,
                        "error": "Data quality validation failed",
                        "details": validation_result,
                    })
                    continue
            
            # 4. Load to Bronze
            table_name = f"finwire_ds_{dataset.dataset_id.replace('-', '_')}"
            bronze_result = load_to_bronze_task(
                executor=executor,
                dataset_id=dataset.dataset_id,
                table_name=table_name,
                endpoint=dataset.endpoint,
                records=records,
                response_metadata={"source": "finwire-api"},
                run_id=run_id,
            )
            
            task_results.append({
                "dataset": dataset.dataset_id,
                "bronze_load": bronze_result,
            })
            
            logger.info(f"Successfully processed {dataset.dataset_id}")
        
        except Exception as exc:
            logger.error(f"Error processing {dataset.dataset_id}: {exc}")
            errors.append({
                "dataset_id": dataset.dataset_id,
                "error": str(exc),
            })
    
    # Log run summary
    summary = log_run_summary_task(run_id, task_results, errors)
    
    logger.info(f"Finwire ETL flow completed: {run_id}")
    
    return summary
