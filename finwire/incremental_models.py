from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any


@dataclass
class WatermarkState:
    """State tracking for incremental extraction."""

    dataset_id: str
    last_successful_pull: datetime | None
    last_watermark_value: str | None
    record_count: int
    state_updated_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset_id": self.dataset_id,
            "last_successful_pull": self.last_successful_pull.isoformat() if self.last_successful_pull else None,
            "last_watermark_value": self.last_watermark_value,
            "record_count": self.record_count,
            "state_updated_at": self.state_updated_at.isoformat(),
        }


@dataclass
class ProcessingError:
    """Represents an error encountered during ETL processing."""

    error_id: str
    run_id: str
    dataset_id: str | None
    endpoint: str | None
    error_type: str
    error_message: str
    stack_trace: str | None
    record_data: dict[str, Any] | None
    severity: str
    occurred_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "error_id": self.error_id,
            "run_id": self.run_id,
            "dataset_id": self.dataset_id,
            "endpoint": self.endpoint,
            "error_type": self.error_type,
            "error_message": self.error_message,
            "stack_trace": self.stack_trace,
            "record_data": self.record_data,
            "severity": self.severity,
            "occurred_at": self.occurred_at.isoformat(),
        }
