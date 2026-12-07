"""Incremental extraction and error handling for Finwire ETL."""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from incremental_models import ProcessingError, WatermarkState

logger = logging.getLogger(__name__)


class IncrementalExtractor:
    """Manages incremental extraction using watermark tracking."""
    
    def __init__(self, logger_instance: logging.Logger | None = None) -> None:
        """Initialize extractor."""
        self.logger = logger_instance or logger
        self.watermark_states: dict[str, WatermarkState] = {}
    
    def load_watermark(
        self,
        dataset_id: str,
        last_pull_dt: datetime | None = None,
        reprocess_window_days: int = 1,
    ) -> datetime:
        """
        Get the watermark (cutoff date) for incremental extraction.
        
        Args:
            dataset_id: Dataset identifier
            last_pull_dt: Last successful pull timestamp
            reprocess_window_days: Number of days to look back
        
        Returns:
            Datetime from which to fetch new records
        """
        now = datetime.now(timezone.utc)
        
        if last_pull_dt is None:
            # First run - fetch last N days
            watermark = now - timedelta(days=reprocess_window_days)
            self.logger.info(
                f"First run for {dataset_id}: "
                f"watermark set to {watermark.isoformat()}"
            )
        else:
            # Reprocess window - go back N days from last pull
            watermark = last_pull_dt - timedelta(days=reprocess_window_days)
            self.logger.info(
                f"Incremental pull for {dataset_id}: "
                f"watermark = {last_pull_dt.isoformat()} - {reprocess_window_days}d = {watermark.isoformat()}"
            )
        
        return watermark
    
    def filter_records_by_watermark(
        self,
        records: list[dict[str, Any]],
        watermark_dt: datetime,
        date_column: str = "record_date",
    ) -> tuple[list[dict[str, Any]], int]:
        """
        Filter records to only include those after watermark.
        
        Args:
            records: Records to filter
            watermark_dt: Watermark datetime
            date_column: Column name containing the date
        
        Returns:
            Tuple of (filtered_records, filtered_count)
        """
        original_count = len(records)
        filtered: list[dict[str, Any]] = []
        
        for record in records:
            date_str = record.get(date_column)
            if not date_str:
                # Include records with missing dates for safety
                filtered.append(record)
                continue
            
            try:
                # Try parsing various date formats
                record_dt: datetime | None = None
                for fmt in ["%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"]:
                    try:
                        record_dt = datetime.strptime(str(date_str), fmt)
                        break
                    except ValueError:
                        continue
                
                if record_dt is None:
                    # Can't parse date, include it
                    filtered.append(record)
                    continue
                
                # Make naive datetime timezone-aware for comparison
                if record_dt.tzinfo is None:
                    record_dt = record_dt.replace(tzinfo=timezone.utc)
                
                if record_dt >= watermark_dt:
                    filtered.append(record)
            except Exception as exc:
                self.logger.warning(
                    f"Error filtering record by date: {exc}, including record"
                )
                filtered.append(record)
        
        self.logger.info(
            f"Filtered {original_count} records by watermark "
            f"{watermark_dt.isoformat()}: kept {len(filtered)}"
        )
        
        return filtered, original_count - len(filtered)
    
    def compute_business_key(
        self,
        record: dict[str, Any],
        key_columns: list[str],
    ) -> str:
        """
        Compute business key hash for deduplication.
        
        Args:
            record: Record to hash
            key_columns: Columns forming the key
        
        Returns:
            SHA256 hex digest of the business key
        """
        aliases: dict[str, list[str]] = {
            "record_id": ["id"],
            "record_code": ["code"],
            "record_date": ["date"],
            "record_year": ["year"],
            "record_period": ["period"],
            "record_quarter": ["quarter"],
        }

        key_parts: list[str] = []
        for col in key_columns:
            value = record.get(col)
            if value is None or str(value).strip() == "":
                for alias in aliases.get(col, []):
                    alias_value = record.get(alias)
                    if alias_value is not None and str(alias_value).strip() != "":
                        value = alias_value
                        break
            key_parts.append(str(value).strip() if value is not None else "")

        if all(part == "" for part in key_parts):
            fallback = json.dumps(record, sort_keys=True, ensure_ascii=False)
            return hashlib.sha256(fallback.encode("utf-8")).hexdigest()

        key_str = "|".join(key_parts)
        return hashlib.sha256(key_str.encode("utf-8")).hexdigest()
    
    def deduplicate_records(
        self,
        records: list[dict[str, Any]],
        key_columns: list[str],
        keep_latest: bool = True,
    ) -> tuple[list[dict[str, Any]], int]:
        """
        Remove duplicate records based on business key.
        
        Args:
            records: Records to deduplicate
            key_columns: Columns forming the business key
            keep_latest: If True, keep last occurrence; else keep first
        
        Returns:
            Tuple of (deduplicated_records, removed_count)
        """
        if not key_columns or not records:
            return records, 0

        if keep_latest:
            latest_positions: dict[str, int] = {}
            for idx, record in enumerate(records):
                key = self.compute_business_key(record, key_columns)
                latest_positions[key] = idx

            keep_indexes = set(latest_positions.values())
            result = [record for idx, record in enumerate(records) if idx in keep_indexes]
        else:
            result: list[dict[str, Any]] = []
            seen: set[str] = set()
            for record in records:
                key = self.compute_business_key(record, key_columns)
                if key not in seen:
                    seen.add(key)
                    result.append(record)

        duplicates_removed = len(records) - len(result)
        
        self.logger.info(
            f"Deduplicated {len(records)} records: "
            f"removed {duplicates_removed}, kept {len(result)}"
        )
        
        return result, duplicates_removed
    
    def update_watermark_state(
        self,
        dataset_id: str,
        last_pull: datetime,
        record_count: int,
        watermark_value: str | None = None,
    ) -> WatermarkState:
        """
        Update watermark state after successful pull.
        
        Args:
            dataset_id: Dataset identifier
            last_pull: Pull timestamp
            record_count: Number of records processed
            watermark_value: Optional explicit watermark value
        
        Returns:
            Updated WatermarkState
        """
        state = WatermarkState(
            dataset_id=dataset_id,
            last_successful_pull=last_pull,
            last_watermark_value=watermark_value,
            record_count=record_count,
            state_updated_at=datetime.now(timezone.utc),
        )
        self.watermark_states[dataset_id] = state
        return state


class ErrorHandler:
    """Manages error handling and quarantine."""
    
    def __init__(self, logger_instance: logging.Logger | None = None) -> None:
        """Initialize error handler."""
        self.logger = logger_instance or logger
        self.quarantine: list[ProcessingError] = []
    
    def create_error(
        self,
        run_id: str,
        dataset_id: str | None,
        endpoint: str | None,
        error: Exception,
        record_data: dict[str, Any] | None = None,
        severity: str = "warning",
    ) -> ProcessingError:
        """
        Create a ProcessingError from an exception.
        
        Args:
            run_id: Run identifier
            dataset_id: Dataset identifier
            endpoint: API endpoint
            error: Exception that occurred
            record_data: Optional record data that failed
            severity: Error severity level
        
        Returns:
            ProcessingError object
        """
        error_id = hashlib.md5(
            f"{run_id}_{dataset_id}_{datetime.now(timezone.utc).isoformat()}".encode()
        ).hexdigest()
        
        import traceback
        
        return ProcessingError(
            error_id=error_id,
            run_id=run_id,
            dataset_id=dataset_id,
            endpoint=endpoint,
            error_type=type(error).__name__,
            error_message=str(error),
            stack_trace=traceback.format_exc(),
            record_data=record_data,
            severity=severity,
            occurred_at=datetime.now(timezone.utc),
        )
    
    def handle_data_validation_error(
        self,
        run_id: str,
        dataset_id: str,
        endpoint: str,
        record_data: dict[str, Any],
        validation_errors: list[str],
        quarantine: bool = True,
    ) -> ProcessingError:
        """
        Handle a data validation error.
        
        Args:
            run_id: Run identifier
            dataset_id: Dataset identifier
            endpoint: API endpoint
            record_data: Record that failed validation
            validation_errors: List of validation error messages
            quarantine: Whether to quarantine the record
        
        Returns:
            ProcessingError object
        """
        error_message = f"Data validation failed: {'; '.join(validation_errors)}"
        
        processing_error = ProcessingError(
            error_id=hashlib.md5(
                f"{dataset_id}_{record_data}".encode()
            ).hexdigest(),
            run_id=run_id,
            dataset_id=dataset_id,
            endpoint=endpoint,
            error_type="DataValidationError",
            error_message=error_message,
            stack_trace=None,
            record_data=record_data,
            severity="warning",
            occurred_at=datetime.now(timezone.utc),
        )
        
        if quarantine:
            self.quarantine.append(processing_error)
            self.logger.warning(
                f"Quarantined record for {dataset_id}: {error_message}"
            )
        
        return processing_error
    
    def get_quarantine_records(self) -> list[dict[str, Any]]:
        """Get all quarantined records as dictionaries."""
        return [error.to_dict() for error in self.quarantine]
    
    def clear_quarantine(self) -> int:
        """Clear quarantine and return count of removed items."""
        count = len(self.quarantine)
        self.quarantine.clear()
        return count
