# Finwire ETL — implementacja i uruchomienie

## 1. Instalacja
```bash
cd finwire
pip install -r requirements.txt
```

## 2. Konfiguracja Databricks
Skonfiguruj `.databrickscfg` (lokalnie lub w katalogu `finwire/`) i profil używany przez skrypty.

## 3. Uruchomienie pipeline
```bash
# Lokalnie
python finwire_etl_main.py --runner local

# Prefect
python finwire_etl_main.py --runner prefect
```

Najczęściej używane flagi:
- `--warehouse-id`
- `--catalog`
- `--skip-quality`
- `--skip-incremental`

## 4. Full load vs incremental
- Full load: `python pull_finwire_full_to_databricks.py`
- Incremental ETL: `python finwire_etl_main.py --runner local`

## 5. Operacyjne SQL-checki
```sql
SELECT * FROM <catalog>.<schema>.finwire_dataset_catalog;
SELECT * FROM <catalog>.<schema>.finwire_pull_errors ORDER BY occurred_at DESC;
SELECT * FROM <catalog>.<schema>.finwire_data_quality_results ORDER BY checked_at DESC;
SELECT * FROM <catalog>.<schema>.finwire_incremental_state;
SELECT * FROM <catalog>.<schema>.quarantine_records ORDER BY occurred_at DESC;
```

## 6. Testy
```bash
pytest test_etl_components.py -v
```
