# Databricks konfiguracja (Finwire)

## Opcja 1: `.databrickscfg`

Plik `~/.databrickscfg`:

```ini
[DEFAULT]
host = https://<workspace>.cloud.databricks.com
token = dapi<token>
```

Uruchomienie:
```bash
python finwire_etl_main.py --profile DEFAULT --warehouse-id <warehouse-id>
```

## Opcja 2: zmienne środowiskowe

```bash
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com
export DATABRICKS_TOKEN=dapi<token>
python finwire_etl_main.py --warehouse-id <warehouse-id>
```

## Szybka diagnostyka

Typowe błędy:
- `cannot configure default credentials` → brak/niepoprawny host lub token.
- `No SQL warehouses available` → brak warehouse w workspace.
- `Could not find a writable catalog` → brak uprawnień do katalogu/schematu.

## Bezpieczeństwo
- Nie commitować tokenów.
- Rotować tokeny regularnie.
- W CI/CD trzymać sekret w zmiennych środowiskowych.
