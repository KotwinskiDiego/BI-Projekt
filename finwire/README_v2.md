# Finwire ETL v2

Pipeline pobiera dane z API Finwire i zapisuje je do Databricks (warstwa bronze i silver) z opcjonalną walidacją jakości i przetwarzaniem przyrostowym.

## Szybki start

```bash
pip install -r requirements.txt
python finwire_etl_main.py --runner local
```

## Główne skrypty
- `finwire_etl_main.py` — główny ETL.
- `pull_finwire_to_databricks.py` — pełny pull Databricks.
- `transform_finwire_to_silver_databricks.py` — rebuild silver.
- `pull_finwire_to_duckdb.py` — lokalna baza DuckDB.

## Dokumentacja
- `ARCHITECTURE.md` — opis warstw i przepływu.
- `IMPLEMENTATION.md` — kroki uruchomienia + operacyjny runbook.
- `DATABRICKS_CONFIG.md` — konfiguracja dostępu Databricks.
- `FULL_VS_INCREMENTAL.md` — który tryb wybrać.
