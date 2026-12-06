# Full load vs incremental

## Full load (all available records from API)

Use:

```bash
python pull_finwire_full_to_databricks.py
```

This calls the full-pull logic from [pull_finwire_to_databricks.py](./pull_finwire_to_databricks.py).

## Incremental pipeline (Prefect/local)

Use:

```bash
python finwire_etl_main.py --runner prefect
```

or

```bash
python finwire_etl_main.py --runner local
```

Incremental behavior is controlled in [config.py](./config.py) and by CLI flags in [finwire_etl_main.py](./finwire_etl_main.py).
