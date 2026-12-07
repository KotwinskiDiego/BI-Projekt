"""Tests for Finwire ETL components."""

import pytest
from datetime import datetime, timezone, timedelta
from data_quality import DataQualityValidator, ValidationSeverity, ValidationReport
from incremental import IncrementalExtractor, ErrorHandler, WatermarkState


class TestDataQualityValidator:
    """Tests for DataQualityValidator."""
    
    @pytest.fixture
    def validator(self):
        return DataQualityValidator()
    
    @pytest.fixture
    def sample_records(self):
        return [
            {"id": "1", "date": "2024-01-01", "value": "100"},
            {"id": "2", "date": "2024-01-02", "value": "200"},
            {"id": "3", "date": "2024-01-03", "value": None},
        ]
    
    def test_completeness_pass(self, validator, sample_records):
        """Test completeness validation when all required fields present."""
        result = validator.validate_completeness(
            rows=sample_records,
            required_columns=["id", "date"],
            min_completeness_pct=90.0
        )
        
        assert result.passed
        assert result.check_name == "completeness"
        assert result.severity == ValidationSeverity.INFO
    
    def test_completeness_fail(self, validator, sample_records):
        """Test completeness validation when completeness too low."""
        result = validator.validate_completeness(
            rows=sample_records,
            required_columns=["value"],
            min_completeness_pct=100.0
        )
        
        assert not result.passed
        assert result.severity == ValidationSeverity.WARNING
    
    def test_uniqueness_pass(self, validator, sample_records):
        """Test uniqueness validation with unique keys."""
        result = validator.validate_uniqueness(
            rows=sample_records,
            key_columns=["id"]
        )
        
        assert result.passed
        assert result.details["duplicates"] == 0
    
    def test_uniqueness_fail(self, validator):
        """Test uniqueness validation with duplicate keys."""
        records = [
            {"id": "1", "value": "a"},
            {"id": "1", "value": "b"},
        ]
        
        result = validator.validate_uniqueness(
            rows=records,
            key_columns=["id"]
        )
        
        assert not result.passed
        assert result.details["duplicates"] == 1
    
    def test_schema_validation_pass(self, validator, sample_records):
        """Test schema validation with all expected columns."""
        result = validator.validate_schema(
            rows=sample_records,
            expected_columns={"id", "date", "value"}
        )
        
        assert result.passed
        assert len(result.details["missing_columns"]) == 0
    
    def test_schema_validation_missing_columns(self, validator, sample_records):
        """Test schema validation with missing columns."""
        result = validator.validate_schema(
            rows=sample_records,
            expected_columns={"id", "date", "value", "extra_column"}
        )
        
        assert not result.passed
        assert "extra_column" in result.details["missing_columns"]
    
    def test_value_ranges_pass(self, validator):
        """Test value range validation within ranges."""
        records = [
            {"amount": 100},
            {"amount": 200},
            {"amount": 150},
        ]
        
        result = validator.validate_value_ranges(
            rows=records,
            ranges={"amount": (50, 250)}
        )
        
        assert result.passed
        assert result.details["violations"] == []
    
    def test_value_ranges_fail(self, validator):
        """Test value range validation with out-of-range values."""
        records = [
            {"amount": 100},
            {"amount": 300},  # Out of range
        ]
        
        result = validator.validate_value_ranges(
            rows=records,
            ranges={"amount": (50, 250)}
        )
        
        assert not result.passed
        assert len(result.details["violations"]) > 0
    
    def test_full_validation(self, validator, sample_records):
        """Test full dataset validation."""
        report = validator.validate_dataset(
            dataset_id="test",
            table_name="test_table",
            rows=sample_records,
            required_columns=["id", "date"],
            key_columns=["id"],
            expected_columns={"id", "date", "value"}
        )
        
        assert isinstance(report, ValidationReport)
        assert report.dataset_id == "test"
        assert report.total_rows == 3
        assert len(report.results) > 0


class TestIncrementalExtractor:
    """Tests for IncrementalExtractor."""
    
    @pytest.fixture
    def extractor(self):
        return IncrementalExtractor()
    
    def test_watermark_first_run(self, extractor):
        """Test watermark calculation for first run."""
        watermark = extractor.load_watermark(
            dataset_id="test",
            last_pull_dt=None,
            reprocess_window_days=1
        )
        
        now = datetime.now(timezone.utc)
        expected = now - timedelta(days=1)
        
        assert abs((watermark - expected).total_seconds()) < 10
    
    def test_watermark_incremental_run(self, extractor):
        """Test watermark calculation for incremental run."""
        last_pull = datetime(2024, 1, 15, tzinfo=timezone.utc)
        
        watermark = extractor.load_watermark(
            dataset_id="test",
            last_pull_dt=last_pull,
            reprocess_window_days=1
        )
        
        expected = last_pull - timedelta(days=1)
        assert watermark == expected
    
    def test_filter_records_by_date(self, extractor):
        """Test filtering records by watermark date."""
        records = [
            {"record_date": "2024-01-01", "id": "1"},
            {"record_date": "2024-01-05", "id": "2"},
            {"record_date": "2024-01-10", "id": "3"},
        ]
        
        watermark = datetime(2024, 1, 5, tzinfo=timezone.utc)
        
        filtered, skipped = extractor.filter_records_by_watermark(
            records=records,
            watermark_dt=watermark
        )
        
        assert len(filtered) == 2  # Records from 1/5 and 1/10
        assert skipped == 1
    
    def test_business_key_hash(self, extractor):
        """Test business key hash generation."""
        record = {
            "id": "123",
            "date": "2024-01-01",
            "code": "ABC"
        }
        
        key = extractor.compute_business_key(
            record=record,
            key_columns=["id", "date", "code"]
        )
        
        assert isinstance(key, str)
        assert len(key) == 64  # SHA256 hex digest
    
    def test_deduplication_keep_latest(self, extractor):
        """Test deduplication keeping latest record."""
        records = [
            {"id": "1", "value": "old", "timestamp": "2024-01-01"},
            {"id": "1", "value": "new", "timestamp": "2024-01-02"},
        ]
        
        unique, removed = extractor.deduplicate_records(
            records=records,
            key_columns=["id"],
            keep_latest=True
        )
        
        assert len(unique) == 1
        assert removed == 1
        assert unique[0]["value"] == "new"
    
    def test_deduplication_keep_first(self, extractor):
        """Test deduplication keeping first record."""
        records = [
            {"id": "1", "value": "old", "timestamp": "2024-01-01"},
            {"id": "1", "value": "new", "timestamp": "2024-01-02"},
        ]
        
        unique, removed = extractor.deduplicate_records(
            records=records,
            key_columns=["id"],
            keep_latest=False
        )
        
        assert len(unique) == 1
        assert removed == 1
        assert unique[0]["value"] == "old"
    
    def test_watermark_state_update(self, extractor):
        """Test watermark state tracking."""
        pulled_at = datetime.now(timezone.utc)
        
        state = extractor.update_watermark_state(
            dataset_id="test",
            last_pull=pulled_at,
            record_count=100,
            watermark_value="2024-01-10"
        )
        
        assert isinstance(state, WatermarkState)
        assert state.dataset_id == "test"
        assert state.record_count == 100
        assert state.last_watermark_value == "2024-01-10"


class TestErrorHandler:
    """Tests for ErrorHandler."""
    
    @pytest.fixture
    def error_handler(self):
        return ErrorHandler()
    
    def test_create_error(self, error_handler):
        """Test error creation from exception."""
        try:
            raise ValueError("Test error")
        except ValueError as e:
            error = error_handler.create_error(
                run_id="run-123",
                dataset_id="test",
                endpoint="/v1/test",
                error=e
            )
        
        assert error.error_type == "ValueError"
        assert error.error_message == "Test error"
        assert error.run_id == "run-123"
    
    def test_data_validation_error(self, error_handler):
        """Test data validation error handling."""
        record = {"id": "1", "value": None}
        
        error = error_handler.handle_data_validation_error(
            run_id="run-123",
            dataset_id="test",
            endpoint="/v1/test",
            record_data=record,
            validation_errors=["value is None", "id is not unique"],
            quarantine=True
        )
        
        assert error.error_type == "DataValidationError"
        assert error in error_handler.quarantine
    
    def test_quarantine_records(self, error_handler):
        """Test quarantine records retrieval."""
        record = {"id": "1"}
        
        error_handler.handle_data_validation_error(
            run_id="run-123",
            dataset_id="test",
            endpoint="/v1/test",
            record_data=record,
            validation_errors=["test error"],
            quarantine=True
        )
        
        quarantine = error_handler.get_quarantine_records()
        
        assert len(quarantine) == 1
        assert quarantine[0]["dataset_id"] == "test"
    
    def test_clear_quarantine(self, error_handler):
        """Test clearing quarantine."""
        error_handler.handle_data_validation_error(
            run_id="run-123",
            dataset_id="test",
            endpoint="/v1/test",
            record_data={"id": "1"},
            validation_errors=["error"],
            quarantine=True
        )
        
        assert len(error_handler.quarantine) == 1
        
        cleared = error_handler.clear_quarantine()
        
        assert cleared == 1
        assert len(error_handler.quarantine) == 0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
