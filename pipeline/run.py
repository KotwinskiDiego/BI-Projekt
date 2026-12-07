import os
from . import config

# Prefect domyślnie zapisuje bazę metadanych w profilu użytkownika. Katalog
# projektu jest dostępny zarówno lokalnie, jak i w środowisku uruchomieniowym.
os.environ.setdefault("PREFECT_HOME", str(config.PREFECT_HOME))

from prefect import flow, task

from . import ingest, transform

@task(retries=2, retry_delay_seconds=5, log_prints=True)
def extract_bronze():
    n = ingest.run()
    print(f"Bronze: {n} rekordów")
    return n

@task(retries=2, retry_delay_seconds=5, log_prints=True)
def clean_silver():
    n_ok, n_bad = transform.run()
    print(f"Silver: {n_ok} | Quarantine: {n_bad}")
    return n_ok, n_bad

@flow(name="gus-pipeline", log_prints=True)
def gus_pipeline():
    extract_bronze()
    clean_silver()


def run_local():
    """Wykonuje caly ETL bez serwera Prefect."""
    bronze_count = ingest.run()
    silver_count, quarantine_count = transform.run()
    print(f"Bronze: {bronze_count} rekordow")
    print(f"Silver: {silver_count} | Quarantine: {quarantine_count}")
    return bronze_count, silver_count, quarantine_count


if __name__ == "__main__":
    # Tryb lokalny: uruchom raz (bez harmonogramu)
    run_local()

    # Aby uruchomić cyklicznie, zamień powyższe na:
    # gus_pipeline.serve(name="gus-daily", cron="0 2 * * *")
