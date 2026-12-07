"""Configuration for Finwire ETL pipeline."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional


@dataclass
class DataQualityConfig:
    """Data Quality Gates configuration."""
    enabled: bool = True
    fail_on_critical: bool = True
    
    # Validation rules
    check_completeness: bool = True
    check_uniqueness: bool = True
    check_schema_conformance: bool = True
    check_value_ranges: bool = True
    
    # Thresholds
    min_completeness_pct: float = 95.0
    max_null_pct: dict[str, float] = field(default_factory=lambda: {
        "record_id": 0.0,
        "record_date": 5.0,
    })


@dataclass
class IncrementalConfig:
    """Incremental extraction configuration."""
    enabled: bool = True
    
    # Watermark strategy: 'timestamp', 'cdc', 'partition', 'hash'
    strategy: str = "timestamp"
    
    # Column to use for watermark tracking
    watermark_column: str = "pulled_at"
    
    # Reprocess window (days) - reprocess N days of data
    reprocess_window_days: int = 1
    
    # Deduplication strategy
    deduplicate: bool = True
    business_key_columns: dict[str, list[str]] = field(default_factory=lambda: {
        "finwire_ds_snapshot": ["_section", "date"],
        "finwire_ds_interest_rates": ["record_date", "record_code"],
        "finwire_ds_cpi_monthly": ["record_date", "record_code"],
        "finwire_ds_cpi_yearly": ["record_year", "record_code"],
        "finwire_ds_fx_table": ["record_date", "record_code"],
        "finwire_ds_public_debt": ["record_date", "_section"],
    })


@dataclass
class LakeHouseConfig:
    """Lake House architecture configuration."""
    
    # Bronze layer (raw)
    bronze_catalog: str = "main"
    bronze_schema: str = "finwire_bronze"
    bronze_table_prefix: str = "finwire_ds_"
    
    # Quarantine layer (errors/anomalies)
    quarantine_schema: str = "finwire_quarantine"
    
    # Silver layer (cleansed)
    silver_catalog: str = "main"
    silver_schema: str = "finwire_silver"
    silver_table_prefix: str = "finwire_slv_"
    
    # Gold layer (business-ready)
    gold_catalog: str = "main"
    gold_schema: str = "finwire_gold"
    gold_table_prefix: str = "finwire_gld_"


@dataclass
class PrefectConfig:
    """Prefect orchestration configuration."""
    
    # Retry policy
    max_retries: int = 3
    retry_delay_seconds: int = 60
    
    # Flow configuration
    flow_name: str = "finwire-etl-pipeline"
    
    # Task tags
    tags: list[str] = field(default_factory=lambda: ["finwire", "etl", "databricks"])
    
    # Monitoring
    enable_monitoring: bool = True
    log_level: str = "INFO"


@dataclass
class ETLConfig:
    """Main ETL configuration."""
    
    # API
    api_base_url: str = "https://public-api.finwire.pl"
    api_timeout_seconds: int = 90
    api_max_retries: int = 5
    
    # Databricks
    databricks_config_file: str = ".databrickscfg"
    databricks_profile: str = "DEFAULT"
    warehouse_id: Optional[str] = None
    
    # Architecture
    lake_house: LakeHouseConfig = field(default_factory=LakeHouseConfig)
    
    # Processing
    incremental: IncrementalConfig = field(default_factory=IncrementalConfig)
    data_quality: DataQualityConfig = field(default_factory=DataQualityConfig)
    prefect: PrefectConfig = field(default_factory=PrefectConfig)
    
    # Batch processing
    batch_size: int = 1000
    delay_between_requests_seconds: float = 0.5
    
    # Tracking
    enable_run_tracking: bool = True
    keep_history_days: int = 90


# Default configuration
DEFAULT_CONFIG = ETLConfig()
