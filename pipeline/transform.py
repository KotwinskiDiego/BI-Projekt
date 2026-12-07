import json

import pandas as pd

from . import config


SILVER_COLUMNS = [
    "var_id", "unit_id", "year", "value",
    "dict_id", "dict_name", "dict_type",
    "_source", "_batch_file",
]


def _identifier(value):
    """Zachowuje identyfikatory jako tekst, bez konwersji np. 2137 na 2137.0."""
    return None if value is None else str(value)


def _metadata(row):
    return {"_source": row["_source"], "_batch_file": row["_source_file"]}


def _parse_statistics(record, metadata):
    """Rozwija odpowiedź zmiennej BDL do obserwacji rocznych."""
    values = record.get("values")
    if not isinstance(values, list):
        values = [record]

    parsed = []
    for observation in values:
        if not isinstance(observation, dict):
            continue
        parsed.append({
            "var_id": _identifier(record.get("id", record.get("varId"))),
            "unit_id": _identifier(record.get("unitId", record.get("unit_id"))),
            "year": observation.get("year", record.get("year")),
            "value": observation.get("val", record.get("val")),
            **metadata,
        })
    return parsed

def _parse(row):
    record = json.loads(row["raw_json"])
    metadata = _metadata(row)
    src = row["_source"]
    if src == "statystyki":
        return _parse_statistics(record, metadata)
    return [{  # slowniki
        "dict_id": _identifier(record.get("id")),
        "dict_name": record.get("name"),
        "dict_type": record.get("type"),
        **metadata,
    }]

def _quality(df):
    # statystyki: klucze niepuste, year w zakresie
    # slowniki: dict_id niepuste
    df = df.copy()
    for column in ("var_id", "unit_id", "dict_id", "dict_name", "dict_type", "_source", "_batch_file"):
        df[column] = df[column].astype("string")
    df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")
    df["value"] = pd.to_numeric(df["value"], errors="coerce").astype("Float64")

    stat = df[df["_source"] == "statystyki"]
    slow = df[df["_source"] == "slowniki"]

    ok_stat = stat["var_id"].notna() & stat["year"].between(1990, 2100)
    ok_slow = slow["dict_id"].notna()

    valid = pd.concat([stat[ok_stat], slow[ok_slow]])
    invalid = pd.concat([
        stat[~ok_stat].assign(_reason="stat_key_or_year"),
        slow[~ok_slow].assign(_reason="dict_id_null"),
    ])
    return valid, invalid

def run():
    files = sorted(config.BRONZE.glob("*.parquet"))
    if not files:
        return 0, 0
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    parsed_rows = []
    for _, row in df.iterrows():
        parsed_rows.extend(_parse(row))
    parsed = pd.DataFrame(parsed_rows, columns=SILVER_COLUMNS)
    valid, invalid = _quality(parsed)

    stamp = pd.Timestamp.utcnow().strftime("%Y%m%d_%H%M%S")
    if len(valid):
        valid.to_parquet(config.SILVER / f"silver_{stamp}.parquet", index=False)
    if len(invalid):
        invalid.to_parquet(config.QUARANTINE / f"quarantine_{stamp}.parquet", index=False)
    return len(valid), len(invalid)
