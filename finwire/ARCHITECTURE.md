# Finwire ETL — architektura

## Cel
Pipeline pobiera dane z API Finwire i zapisuje je do Databricks w modelu:
- **Bronze**: surowe dane + metadane techniczne,
- **Silver**: dane oczyszczone i deduplikowane,
- **Quarantine**: rekordy/problemowe przypadki do analizy.

## Warstwy danych

### Bronze (`finwire_ds_*`)
Przechowuje rekordy źródłowe i metadane:
- `run_id`, `pulled_at`, `dataset_id`, `endpoint`
- `record` (oryginalny JSON), `response_info`
- pola techniczne rekordu (`record_id`, `record_date`, itp.)
- kolumny spłaszczone `f_*`

Dodatkowo tabele kontrolne:
- `finwire_dataset_catalog`
- `finwire_pull_errors`
- `finwire_data_quality_results`
- `finwire_incremental_state`

### Silver (`finwire_slv_*`)
Warstwa analityczna budowana z Bronze:
- deduplikacja po business key,
- normalizacja wybranych typów/pól,
- dodane metadane przetworzenia (`silver_loaded_at`).

### Quarantine (`quarantine_records`)
Składuje błędy i rekordy wymagające ręcznej analizy.

## Główne komponenty
- `finwire_etl_main.py` — lekki entrypoint CLI.
- `etl_core.py` — główna logika pipeline Databricks.
- `api_datasets.py` — definicje datasetów API.
- `api_http_client.py` — klient HTTP do API Finwire.
- `databricks_sql_executor.py` — wykonawca SQL dla Databricks.
- `incremental.py` + `incremental_models.py` — incremental i modele błędów/stanu.
- `data_quality.py` + `data_quality_models.py` — walidator i modele raportów.
- `orchestration.py` + `prefect_compat.py` — taski/flow i warstwa zgodności Prefect.
- `transform_finwire_to_silver_databricks.py` — przebudowa silver z bronze.
- `../gus/gus_prefect.py` — osobny Prefect pipeline dla GUS.
- `../orchestration_master.py` — pipeline nadrzędny uruchamiający Finwire i GUS.

## Przepływ
1. Pobranie danych z API.
2. Logika incremental (watermark + deduplikacja).
3. Walidacja jakości danych.
4. Zapis do Bronze.
5. Budowa/odświeżenie Silver.
6. Logowanie błędów do `finwire_pull_errors` i `quarantine_records`.

## Tryby uruchomienia
- **Incremental ETL:** `python finwire_etl_main.py --runner local` (lub `--runner prefect`)
- **Full pull:** `python pull_finwire_full_to_databricks.py`

## Uwagi
- Konfiguracja dostępu Databricks: `DATABRICKS_CONFIG.md`
- Parametry pipeline: `config.py`
- Testy komponentów: `pytest test_etl_components.py -v`
