import hashlib
import json
from datetime import datetime, timezone

import pandas as pd

from . import config


def _hash(path):
    return hashlib.md5(path.read_bytes()).hexdigest()


def _records_from_document(raw, source_name):
    """Zwraca rekordy domenowe z odpowiedzi API BDL.

    API opakowuje słowniki w ``results``. Dla statystyk każdy element
    ``results`` opisuje zmienną, a wartości roczne są rozwijane dopiero
    w warstwie silver; tutaj zachowujemy całe źródłowe rekordy wraz z
    identyfikatorem jednostki.
    """
    if isinstance(raw, list):
        return raw
    if not isinstance(raw, dict):
        return []

    results = raw.get("results")
    if not isinstance(results, list):
        return [raw]

    if source_name != "statystyki":
        return results

    context = {
        key: raw[key]
        for key in ("unitId", "unitName", "aggregateId")
        if key in raw
    }
    return [{**context, **record} for record in results if isinstance(record, dict)]


def _load_folder(folder, source_name):
    rows = []
    for path in sorted(folder.glob("*.json")):
        raw = json.loads(path.read_text(encoding="utf-8"))
        records = _records_from_document(raw, source_name)
        for rec in records:
            rows.append({
                "raw_json":      json.dumps(rec, ensure_ascii=False),
                "_source":       source_name,
                "_source_file":  path.name,
                "_ingestion_ts": datetime.now(timezone.utc).isoformat(),
                "_file_hash":    _hash(path),
            })
    return rows

def run():
    rows = _load_folder(config.SLOWNIKI, "slowniki") \
         + _load_folder(config.STATYSTYKI, "statystyki")
    if not rows:
        return 0
    df = pd.DataFrame(rows)
    out = config.BRONZE / f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    df.to_parquet(out, index=False)
    return len(df)
