"""Data Quality validation using Great Expectations principles."""

from __future__ import annotations

import logging
from typing import Any

from data_quality_models import ValidationReport, ValidationResult, ValidationSeverity

logger = logging.getLogger(__name__)


class DataQualityValidator:
    """Validates data quality based on Great Expectations principles."""
    
    def __init__(self, logger_instance: logging.Logger | None = None) -> None:
        """Initialize validator."""
        self.logger = logger_instance or logger
    
    def validate_completeness(
        self,
        rows: list[dict[str, Any]],
        required_columns: list[str],
        min_completeness_pct: float = 95.0,
    ) -> ValidationResult:
        """
        Validate that required columns have minimum completeness.
        
        Args:
            rows: List of records to validate
            required_columns: Columns that should be complete
            min_completeness_pct: Minimum % of non-null values required
        
        Returns:
            ValidationResult with completeness check results
        """
        if not rows:
            return ValidationResult(
                check_name="completeness",
                passed=False,
                severity=ValidationSeverity.CRITICAL,
                message="No rows to validate",
            )
        
        completeness_by_column: dict[str, float] = {}
        total_rows = len(rows)
        
        for col in required_columns:
            non_null_count = sum(
                1 for row in rows
                if row.get(col) is not None and str(row.get(col)).strip()
            )
            completeness = (non_null_count / total_rows * 100) if total_rows > 0 else 0
            completeness_by_column[col] = completeness
        
        min_completeness = min(completeness_by_column.values()) if completeness_by_column else 0
        passed = min_completeness >= min_completeness_pct
        
        return ValidationResult(
            check_name="completeness",
            passed=passed,
            severity=ValidationSeverity.WARNING if not passed else ValidationSeverity.INFO,
            message=f"Column completeness check: {min_completeness:.1f}% >= {min_completeness_pct}%",
            details={
                "min_completeness_pct": min_completeness_pct,
                "actual_completeness": min_completeness,
                "by_column": completeness_by_column,
            },
        )
    
    def validate_uniqueness(
        self,
        rows: list[dict[str, Any]],
        key_columns: list[str],
    ) -> ValidationResult:
        """
        Validate uniqueness of business key.
        
        Args:
            rows: List of records to validate
            key_columns: Columns forming the business key
        
        Returns:
            ValidationResult with uniqueness check results
        """
        if not rows or not key_columns:
            return ValidationResult(
                check_name="uniqueness",
                passed=True,
                severity=ValidationSeverity.INFO,
                message="Uniqueness check skipped (no rows or keys)",
            )
        
        seen_keys: set[str] = set()
        duplicates: list[dict[str, Any]] = []
        
        for row in rows:
            key_tuple = tuple(str(row.get(col, "")) for col in key_columns)
            key_str = "|".join(key_tuple)
            
            if key_str in seen_keys:
                duplicates.append(row)
            else:
                seen_keys.add(key_str)
        
        passed = len(duplicates) == 0
        
        return ValidationResult(
            check_name="uniqueness",
            passed=passed,
            severity=ValidationSeverity.WARNING if duplicates else ValidationSeverity.INFO,
            message=f"Found {len(duplicates)} duplicate records",
            details={
                "key_columns": key_columns,
                "total_records": len(rows),
                "unique_keys": len(seen_keys),
                "duplicates": len(duplicates),
                "sample_duplicates": duplicates[:5],
            },
        )
    
    def validate_schema(
        self,
        rows: list[dict[str, Any]],
        expected_columns: set[str],
    ) -> ValidationResult:
        """
        Validate that rows conform to expected schema.
        
        Args:
            rows: List of records to validate
            expected_columns: Expected column names
        
        Returns:
            ValidationResult with schema conformance check results
        """
        if not rows:
            return ValidationResult(
                check_name="schema",
                passed=True,
                severity=ValidationSeverity.INFO,
                message="Schema check skipped (no rows)",
            )
        
        actual_columns: set[str] = set()
        for row in rows:
            actual_columns.update(row.keys())
        
        missing_columns = expected_columns - actual_columns
        extra_columns = actual_columns - expected_columns
        
        passed = len(missing_columns) == 0
        
        return ValidationResult(
            check_name="schema",
            passed=passed,
            severity=ValidationSeverity.ERROR if missing_columns else ValidationSeverity.INFO,
            message=f"Schema validation: {len(missing_columns)} missing, {len(extra_columns)} extra",
            details={
                "expected_columns": sorted(expected_columns),
                "actual_columns": sorted(actual_columns),
                "missing_columns": sorted(missing_columns),
                "extra_columns": sorted(extra_columns),
            },
        )
    
    def validate_value_ranges(
        self,
        rows: list[dict[str, Any]],
        ranges: dict[str, tuple[Any, Any]],
    ) -> ValidationResult:
        """
        Validate that numeric columns are within expected ranges.
        
        Args:
            rows: List of records to validate
            ranges: Mapping of column name to (min, max) tuple
        
        Returns:
            ValidationResult with range check results
        """
        if not rows:
            return ValidationResult(
                check_name="value_ranges",
                passed=True,
                severity=ValidationSeverity.INFO,
                message="Value range check skipped (no rows)",
            )
        
        violations: list[dict[str, Any]] = []
        
        for col, (min_val, max_val) in ranges.items():
            for idx, row in enumerate(rows):
                value = row.get(col)
                if value is None:
                    continue
                
                try:
                    numeric_value = float(value) if isinstance(value, str) else value
                    if numeric_value < min_val or numeric_value > max_val:
                        violations.append({
                            "row_index": idx,
                            "column": col,
                            "value": value,
                            "min": min_val,
                            "max": max_val,
                        })
                except (ValueError, TypeError):
                    pass
        
        passed = len(violations) == 0
        
        return ValidationResult(
            check_name="value_ranges",
            passed=passed,
            severity=ValidationSeverity.WARNING if violations else ValidationSeverity.INFO,
            message=f"Found {len(violations)} out-of-range values",
            details={
                "ranges": {k: {"min": v[0], "max": v[1]} for k, v in ranges.items()},
                "violations": violations[:10],
            },
        )
    
    def validate_dataset(
        self,
        dataset_id: str,
        table_name: str,
        rows: list[dict[str, Any]],
        required_columns: list[str] | None = None,
        key_columns: list[str] | None = None,
        expected_columns: set[str] | None = None,
        value_ranges: dict[str, tuple[Any, Any]] | None = None,
        min_completeness_pct: float = 95.0,
    ) -> ValidationReport:
        """
        Perform comprehensive validation on a dataset.
        
        Args:
            dataset_id: Dataset identifier
            table_name: Table name
            rows: Records to validate
            required_columns: Columns that must be complete
            key_columns: Columns forming business key
            expected_columns: Expected schema
            value_ranges: Numeric ranges to validate
            min_completeness_pct: Minimum completeness threshold
        
        Returns:
            ValidationReport with all check results
        """
        report = ValidationReport(
            dataset_id=dataset_id,
            table_name=table_name,
            total_rows=len(rows),
        )
        
        # Completeness check
        if required_columns:
            result = self.validate_completeness(rows, required_columns, min_completeness_pct)
            report.results.append(result)
        
        # Uniqueness check
        if key_columns:
            result = self.validate_uniqueness(rows, key_columns)
            report.results.append(result)
        
        # Schema conformance check
        if expected_columns:
            result = self.validate_schema(rows, expected_columns)
            report.results.append(result)
        
        # Value range check
        if value_ranges:
            result = self.validate_value_ranges(rows, value_ranges)
            report.results.append(result)
        
        return report
