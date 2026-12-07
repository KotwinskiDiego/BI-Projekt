# Finwire ETL — skrót

## Co jest w projekcie
- `finwire_etl_main.py` — pipeline Databricks (bronze + silver + quality + incremental).
- `pull_finwire_to_databricks.py` — pełny pull danych do Databricks.
- `pull_finwire_full_to_databricks.py` — prosty wrapper uruchamiający pełny pull.
- `transform_finwire_to_silver_databricks.py` — przebudowa tabel silver z bronze.
- `pull_finwire_to_duckdb.py` — lokalny pull danych do DuckDB.

## Jak uruchamiać
```bash
# Lokalny runner ETL
python finwire_etl_main.py --runner local

# Prefect runner ETL
python finwire_etl_main.py --runner prefect

# Full load Databricks
python pull_finwire_full_to_databricks.py
```

## Najważniejsze flagi
- `--config-file`, `--profile`, `--warehouse-id`, `--catalog`
- `--skip-quality`
- `--skip-incremental`
- `--runner local|prefect`

## Gdzie sprawdzać konfigurację
- Databricks auth i profile: `DATABRICKS_CONFIG.md`
- Parametry pipeline: `config.py`
- Porównanie full vs incremental: `FULL_VS_INCREMENTAL.md`
