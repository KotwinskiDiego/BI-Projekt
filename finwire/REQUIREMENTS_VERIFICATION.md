# Finwire ETL — weryfikacja wymagań

## 1) Bronze layer
- [x] Surowe rekordy + metadane techniczne (`run_id`, `pulled_at`, `dataset_id`, `endpoint`, `record`, `response_info`).
- [x] Tabele kontrolne (`finwire_dataset_catalog`, `finwire_pull_errors`, `finwire_incremental_state`, `finwire_data_quality_results`).

## 2) Silver layer
- [x] Transformacja i deduplikacja danych z bronze.
- [x] Tworzenie tabel `finwire_slv_*` przez `transform_finwire_to_silver_databricks.py` i ETL main.

## 3) Incremental extraction
- [x] Watermark (`IncrementalExtractor.load_watermark`).
- [x] Filtrowanie po dacie (`filter_records_by_watermark`).
- [x] Deduplikacja po business key (`deduplicate_records`).

## 4) Data quality
- [x] Completeness.
- [x] Uniqueness.
- [x] Schema conformance.
- [x] Value ranges.

## 5) Error handling / quarantine
- [x] Obiekt błędu i bufor quarantine (`ErrorHandler`).
- [x] Persistowanie błędów run-time do tabel błędów i quarantine w ETL main.

## 6) Orkiestracja
- [x] Runner lokalny.
- [x] Runner Prefect.

## Testy
- Komponenty jakości/incremental/error: `pytest test_etl_components.py -v`.
