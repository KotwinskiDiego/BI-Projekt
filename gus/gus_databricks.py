"""
GUS -> Databricks (zamiast DuckDB), z opcjonalnym pobieraniem danych z API BDL.

Wymagane pliki obok siebie:
  gus_duckdb.py  – Twój dotychczasowy kod GUS (bez zmian; zapis do DuckDB po prostu nie jest używany)
  finwire_etl.py   – Twój kod finwire (stąd bierzemy executor SQL, wybór warehouse, catalog/schema)

Przepływ (etapy można uruchamiać osobno i wznawiać):
  fetch      API BDL -> tabela bronze `gus_bdl_raw` (tylko --source api; z budżetem żądań i checkpointem)
  silver     pliki albo bronze -> tabele silver_* w Databricks (te same transformacje co wcześniej)
  quarterly  silver_* (roczne) -> silver_*_kw (kwartalne, interpolacja jak wcześniej)

Przykłady:
  python gus_databricks.py --only terc,wynagrodzenia                    # pliki -> Databricks, część tabel
  python gus_databricks.py --discover "wynagrodzenie"                   # szukanie ID zmiennych w BDL
  python gus_databricks.py --source api --stage fetch --only grunty --max-requests 80
  python gus_databricks.py --source api --only grunty                   # fetch (wznowienie) + silver + kwartalne
  python gus_databricks.py --runner prefect --source files              # uruchomienie jako Prefect flow
"""
from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import sys
import tempfile
import time
import types
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import numpy as np
import pandas as pd

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

# gus_duckdb.py importuje duckdb na poziomie modułu; tu nie jest potrzebny.
try:
    import duckdb  # noqa: F401
except ImportError:
    sys.modules["duckdb"] = types.ModuleType("duckdb")

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementState



from finwire.pull_finwire_to_databricks import (
    DatabricksSqlExecutor,
    choose_warehouse_id,
    ensure_warehouse_running,
    quote_ident,
    resolve_catalog_and_schema,
    resolve_databricks_config_path,
)
from gus_duckdb import (
    MISSING_ATTRS,
    _find_col,
    build_silver_terc,
    check_aggregate_preserved,
    disaggregate_smooth,
    disaggregate_stock,
    find_file,
    process_aktywnosc_pivot,
    process_ceny_pivot,
    process_demografia_xlsx,
    process_long_gmi,
    process_long_woj,
)

CURRENT_YEAR = date.today().year
BDL_BASE_URL = "https://bdl.stat.gov.pl/api/v1"
PAGE_SIZE = 100
YEARS_PER_REQUEST = 10  # ostrożny limit lat na jedno żądanie; sprawdź w dokumentacji BDL i ewentualnie zwiększ

RAW_T, VAR_T, ATTR_T, PROG_T = "gus_bdl_raw", "gus_bdl_variables", "gus_bdl_attributes", "gus_bdl_progress"

FILE_KEYWORDS = {
    "terc": "TERC_Urzedowy",
    "mediana": "Mediana_zam2",
    "srednia": "Srednia_zam2",
    "wynagrodzenia": "Średnie_wynagrodzenie",
    "grunty": "Ilość_mieszkań_w_gminie",
    "uslugi": "47KATEGORIEUSLUG",
    "aktywnosc": "Aktywność_Ekonomiczna",
    "demografia": "Zmiana_Ludności",
}
DATASET_ROLES = {
    "ceny_mieszkan": ["mediana", "srednia"],
    "wynagrodzenia": ["wynagrodzenia"],
    "grunty": ["grunty"],
    "ceny_uslug": ["uslugi"],
    "aktywnosc": ["aktywnosc"],
    "demografia": ["demografia"],
}
ALL_DATASETS = ["terc"] + list(DATASET_ROLES)


# ═════════════════════════ KONFIGURACJA API BDL ═════════════════════════
@dataclass
class BdlSpec:
    shape: str                      # 'long' | 'pivot' | 'xlsx' – kształt pliku, który oczekuje Twoja transformacja
    unit_level: int                 # 2=woj, 5=powiat, 6=gmina
    variable_ids: list = field(default_factory=list)
    year_from: int = 2010
    year_to: int = CURRENT_YEAR
    dims: dict = field(default_factory=dict)   # long: {'n1': 'Nazwa kolumny w eksporcie', ...}
    header: str = ""                           # pivot/xlsx: szablon nagłówka kolumny, pola: {n1} {n2} {n3} {year} {unit}


# UWAGA: variable_ids są PUSTE celowo – nie znam ID Twoich zmiennych i nie mogłem odpytać BDL.
# Znajdź je przez:  python gus_databricks.py --discover "tekst"
# Nazwy kolumn w `dims` muszą pasować do tego, czego szuka gus_pipeline (np. 'Okres' dla kwartałów,
# 'Wynagrodzenie...' dla rodzaju wynagrodzenia, 'Rodzaje usług' dla kategorii, 'Grunty...' dla kategorii gruntów).
BDL_SPECS: dict[str, BdlSpec] = {
    "mediana": BdlSpec("pivot", 5, header="{n1};{n2};{year}"),           # np. 'rynek wtórny;do 40 m2;2020'
    "srednia": BdlSpec("pivot", 5, header="{n1};{n2};{year}"),
    "wynagrodzenia": BdlSpec("long", 2, dims={"n1": "Wynagrodzenie", "n2": "Okres"}),
    "grunty": BdlSpec("long", 6, dims={"n1": "Grunty pod budownictwo mieszkaniowe"}),
    "uslugi": BdlSpec("long", 2, dims={"n1": "Rodzaje usług"}),
    "aktywnosc": BdlSpec("pivot", 2, header="{n1};{n2};{n3};wartość liczbowa;{year};[{unit}]"),
    "demografia": BdlSpec("xlsx", 6, header="{year}"),
}


class SourceUnavailable(Exception):
    pass


class BudgetExhausted(Exception):
    pass


# ═════════════════════════ SINK: DATABRICKS ═════════════════════════
def _lit(v) -> str:
    """Literał SQL (Databricks): backslash też trzeba escape'ować."""
    if v is None:
        return "NULL"
    if isinstance(v, (bool, np.bool_)):
        return "TRUE" if v else "FALSE"
    try:
        if pd.isna(v):
            return "NULL"
    except (TypeError, ValueError):
        pass
    if isinstance(v, (int, np.integer)):
        return str(int(v))
    if isinstance(v, (float, np.floating)):
        return repr(float(v)) if math.isfinite(v) else "NULL"
    return "'" + str(v).replace("\\", "\\\\").replace("'", "''") + "'"


def _s(x):
    return None if x is None else str(x)


def _sql_type(s: pd.Series) -> str:
    if pd.api.types.is_bool_dtype(s):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(s):
        return "BIGINT"
    if pd.api.types.is_float_dtype(s):
        return "DOUBLE"
    return "STRING"


class DatabricksSink:
    def __init__(self, executor: DatabricksSqlExecutor, chunk_rows: int = 2000) -> None:
        self.ex = executor
        self.chunk_rows = chunk_rows
        self.cache: dict[str, pd.DataFrame] = {}   # ramki zapisane w tym uruchomieniu (oszczędza odczyt)

    def fq(self, table: str) -> str:
        return f"{quote_ident(self.ex.catalog)}.{quote_ident(self.ex.schema)}.{quote_ident(table)}"

    def query(self, sql: str) -> list:
        """SELECT z obsługą wielu chunków wyniku."""
        c = self.ex.client
        r = c.statement_execution.execute_statement(
            statement=sql, warehouse_id=self.ex.warehouse_id,
            catalog=self.ex.catalog, schema=self.ex.schema,
            wait_timeout="30s", on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
        )
        while r.status and r.status.state in {StatementState.PENDING, StatementState.RUNNING}:
            time.sleep(1.0)
            r = c.statement_execution.get_statement(r.statement_id)
        if not r.status or r.status.state != StatementState.SUCCEEDED:
            msg = r.status.error.message if r.status and r.status.error else "unknown"
            raise RuntimeError(f"Databricks SQL failed: {msg}")
        rows = list(r.result.data_array or []) if r.result else []
        nxt = r.result.next_chunk_index if r.result else None
        while nxt is not None:
            ch = c.statement_execution.get_statement_result_chunk_n(r.statement_id, nxt)
            rows.extend(ch.data_array or [])
            nxt = ch.next_chunk_index
        return rows

    def describe(self, table: str) -> list[tuple[str, str]]:
        cols = []
        for r in self.query(f"DESCRIBE TABLE {self.fq(table)}"):
            if not r or not r[0] or str(r[0]).startswith("#"):
                break
            cols.append((r[0], str(r[1])))
        return cols

    def exists(self, table: str) -> bool:
        try:
            self.describe(table)
            return True
        except RuntimeError:
            return False

    def insert_rows(self, table: str, columns: list, rows: list) -> None:
        if not rows:
            return
        col_sql = ", ".join(quote_ident(c) for c in columns)
        for i in range(0, len(rows), self.chunk_rows):
            part = rows[i:i + self.chunk_rows]
            values = ",\n".join("(" + ", ".join(_lit(v) for v in row) + ")" for row in part)
            self.ex.execute(f"INSERT INTO {self.fq(table)} ({col_sql}) VALUES {values}")

    def write(self, df: pd.DataFrame, table: str) -> int:
        """CREATE OR REPLACE + wsadowe INSERT-y (zamiennik _safe_write z DuckDB)."""
        if df is None or len(df.columns) == 0:
            print(f"  ⚠️  {table}: brak kolumn – pomijam")
            return 0
        if df.columns.duplicated().any():
            raise ValueError(f"{table}: zduplikowane kolumny {list(df.columns)}")
        defs = ", ".join(f"{quote_ident(c)} {_sql_type(df[c])}" for c in df.columns)
        self.ex.execute(f"CREATE OR REPLACE TABLE {self.fq(table)} ({defs}) USING DELTA")
        self.insert_rows(table, list(df.columns), list(df.itertuples(index=False, name=None)))
        cnt = int(self.query(f"SELECT COUNT(*) FROM {self.fq(table)}")[0][0])
        print(f"  {'✓' if cnt == len(df) else '⚠️'} {table:<34} | źródło: {len(df):>8,} | w bazie: {cnt:>8,}")
        self.cache[table] = df.copy()
        return cnt

    def read_df(self, table: str, where: str | None = None, by: str | None = None) -> pd.DataFrame:
        """Odczyt do pandas; `by` = kolumna (np. 'rok'), po której tniemy odczyt na kawałki."""
        if where is None and table in self.cache:
            return self.cache[table].copy()
        cols = self.describe(table)
        names = [c for c, _ in cols]
        base = f"({where})" if where else "TRUE"
        if by:
            vals = [r[0] for r in self.query(f"SELECT DISTINCT {quote_ident(by)} FROM {self.fq(table)} WHERE {base}")]
            slices = [f"{base} AND {quote_ident(by)} = {int(v)}" for v in vals if v is not None]
            slices.append(f"{base} AND {quote_ident(by)} IS NULL")
        else:
            slices = [base]
        rows: list = []
        for w in slices:
            rows.extend(self.query(f"SELECT * FROM {self.fq(table)} WHERE {w}"))
        df = pd.DataFrame(rows, columns=names)
        for name, typ in cols:
            t = typ.lower()
            if t in ("bigint", "int", "smallint", "tinyint"):
                df[name] = pd.to_numeric(df[name]).astype("Int64")
            elif t in ("double", "float") or t.startswith("decimal"):
                df[name] = pd.to_numeric(df[name]).astype(float)
            elif t == "boolean":
                df[name] = df[name].map(lambda x: None if x is None else str(x).lower() == "true")
        return df


# ═════════════════════════ KLIENT API BDL ═════════════════════════
class BdlClient:
    def __init__(self, client_id: str | None = None, max_requests: int | None = None,
                 delay: float = 0.3, timeout: int = 60, max_retries: int = 5,
                 base_url: str = BDL_BASE_URL) -> None:
        self.client_id, self.max_requests, self.delay = client_id, max_requests, delay
        self.timeout, self.max_retries, self.base_url = timeout, max_retries, base_url.rstrip("/")
        self.used = 0

    def get(self, path: str, params: list | None = None) -> dict:
        q = [("format", "json"), ("lang", "pl")] + list(params or [])
        url = f"{self.base_url}{path}?{urlencode(q)}"
        headers = {"Accept": "application/json", "User-Agent": "gus-bdl-etl/1.0"}
        if self.client_id:
            headers["X-ClientId"] = self.client_id
        for attempt in range(self.max_retries + 1):
            if self.max_requests is not None and self.used >= self.max_requests:
                raise BudgetExhausted(f"wyczerpany budżet {self.max_requests} żądań")
            self.used += 1
            time.sleep(self.delay)
            try:
                with urlopen(Request(url, headers=headers), timeout=self.timeout) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except HTTPError as exc:
                if exc.code in (429, 500, 502, 503, 504) and attempt < self.max_retries:
                    ra = exc.headers.get("Retry-After")
                    wait = int(ra) if ra and ra.isdigit() else 2 ** attempt * 2
                    if wait > 120:
                        raise BudgetExhausted(f"limit API (HTTP {exc.code}), odczekaj ~{wait}s i wznów") from exc
                    print(f"  HTTP {exc.code} {path}; próba {attempt + 1}, czekam {wait}s")
                    time.sleep(wait)
                    continue
                body = exc.read().decode("utf-8", "replace")[:300]
                raise RuntimeError(f"HTTP {exc.code} GET {path}: {body}") from exc
            except URLError as exc:
                if attempt >= self.max_retries:
                    raise RuntimeError(f"Błąd sieci GET {path}: {exc}") from exc
                time.sleep(2 ** attempt * 2)
        raise RuntimeError(f"Brak odpowiedzi GET {path}")


def discover(bdl: BdlClient, text: str) -> None:
    p = bdl.get("/variables/search", [("name", text), ("page-size", PAGE_SIZE)])
    results = p.get("results", [])
    print(f"Znaleziono {p.get('totalRecords', len(results))} zmiennych dla '{text}' (pokazuję {len(results)}):")
    print("  id | poziom | n1 | n2 | jednostka")
    for v in results:
        print(f"  {v.get('id')} | {v.get('level')} | {v.get('n1')} | {v.get('n2')} | {v.get('measureUnitName')}")
    print("Wpisz wybrane id do BDL_SPECS[...].variable_ids.")


# ═════════════════════════ BRONZE: POBIERANIE ═════════════════════════
def ensure_bdl_tables(sink: DatabricksSink) -> None:
    ddl = {
        RAW_T: "variable_id STRING, unit_level INT, unit_id STRING, unit_name STRING, year INT, "
               "val DOUBLE, attr_id INT, run_id STRING, pulled_at TIMESTAMP",
        VAR_T: "variable_id STRING, subject_id STRING, n1 STRING, n2 STRING, n3 STRING, "
               "measure_unit STRING, period_id STRING, meta_json STRING",
        ATTR_T: "attr_id INT, symbol STRING, name STRING",
        PROG_T: "variable_id STRING, unit_level INT, year_from INT, year_to INT, next_page INT, "
                "status STRING, rows_loaded BIGINT, updated_at TIMESTAMP",
    }
    for t, cols in ddl.items():
        sink.ex.execute(f"CREATE TABLE IF NOT EXISTS {sink.fq(t)} ({cols}) USING DELTA")


def ensure_attributes(bdl: BdlClient, sink: DatabricksSink) -> None:
    if int(sink.query(f"SELECT COUNT(*) FROM {sink.fq(ATTR_T)}")[0][0]) > 0:
        return
    page, rows = 0, []
    while True:
        p = bdl.get("/attributes", [("page", page), ("page-size", PAGE_SIZE)])
        rows += [[a.get("id"), a.get("symbol"), a.get("name")] for a in p.get("results", [])]
        if not (p.get("links") or {}).get("next"):
            break
        page += 1
    sink.insert_rows(ATTR_T, ["attr_id", "symbol", "name"], rows)


def ensure_variable_meta(bdl: BdlClient, sink: DatabricksSink, var: str) -> None:
    if sink.query(f"SELECT 1 FROM {sink.fq(VAR_T)} WHERE variable_id = {_lit(str(var))} LIMIT 1"):
        return
    p = bdl.get(f"/variables/{var}")
    sink.insert_rows(VAR_T,
                     ["variable_id", "subject_id", "n1", "n2", "n3", "measure_unit", "period_id", "meta_json"],
                     [[str(var), _s(p.get("subjectId")), p.get("n1"), p.get("n2"), p.get("n3"),
                       p.get("measureUnitName"), _s(p.get("periodId")), json.dumps(p, ensure_ascii=False)]])


def _save_progress(sink, var, level, y0, y1, next_page, status, rows_loaded) -> None:
    key = f"variable_id = {_lit(str(var))} AND unit_level = {level} AND year_from = {y0} AND year_to = {y1}"
    sink.ex.execute(f"DELETE FROM {sink.fq(PROG_T)} WHERE {key}")
    sink.insert_rows(PROG_T,
                     ["variable_id", "unit_level", "year_from", "year_to", "next_page", "status",
                      "rows_loaded", "updated_at"],
                     [[str(var), level, y0, y1, next_page, status, rows_loaded,
                       datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")]])


def fetch_chunk(bdl: BdlClient, sink: DatabricksSink, var: str, level: int, y0: int, y1: int, run_id: str) -> str:
    """Jedna jednostka pracy: (zmienna, poziom, zakres lat). Wznawia od ostatniej zapisanej strony."""
    key = f"variable_id = {_lit(str(var))} AND unit_level = {level} AND year_from = {y0} AND year_to = {y1}"
    prog = sink.query(f"SELECT status, next_page, rows_loaded FROM {sink.fq(PROG_T)} WHERE {key}")
    if prog and prog[0][0] == "done":
        return "done"
    page = int(prog[0][1]) if prog else 0
    loaded = int(prog[0][2] or 0) if prog else 0
    if page == 0:
        sink.ex.execute(f"DELETE FROM {sink.fq(RAW_T)} WHERE variable_id = {_lit(str(var))} "
                        f"AND unit_level = {level} AND year BETWEEN {y0} AND {y1}")
    pulled = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    cols = ["variable_id", "unit_level", "unit_id", "unit_name", "year", "val", "attr_id", "run_id", "pulled_at"]
    while True:
        params = [("unit-level", level)] + [("year", y) for y in range(y0, y1 + 1)] \
                 + [("page", page), ("page-size", PAGE_SIZE)]
        p = bdl.get(f"/data/by-variable/{var}", params)
        batch = []
        for unit in p.get("results", []):
            for v in unit.get("values", []):
                batch.append([str(var), level, unit.get("id"), unit.get("name"), int(v["year"]),
                              v.get("val"), v.get("attrId"), run_id, pulled])
        sink.insert_rows(RAW_T, cols, batch)
        loaded += len(batch)
        has_next = bool((p.get("links") or {}).get("next"))
        page += 1
        _save_progress(sink, var, level, y0, y1, page, "partial" if has_next else "done", loaded)
        if not has_next:
            return "done"


def estimate_requests(spec: BdlSpec) -> int:
    units = {0: 1, 1: 7, 2: 16, 3: 17, 4: 73, 5: 380, 6: 2480}.get(spec.unit_level, 500)
    chunks = math.ceil((spec.year_to - spec.year_from + 1) / YEARS_PER_REQUEST)
    return len(spec.variable_ids) * (math.ceil(units / PAGE_SIZE) * chunks + 1)


def spec_complete(sink: DatabricksSink, spec: BdlSpec) -> bool:
    if not spec.variable_ids:
        return False
    ids = ", ".join(_lit(str(v)) for v in spec.variable_ids)
    n_exp = len(spec.variable_ids) * math.ceil((spec.year_to - spec.year_from + 1) / YEARS_PER_REQUEST)
    n_done = int(sink.query(
        f"SELECT COUNT(*) FROM {sink.fq(PROG_T)} WHERE variable_id IN ({ids}) AND unit_level = {spec.unit_level} "
        f"AND status = 'done' AND year_from >= {spec.year_from} AND year_to <= {spec.year_to}")[0][0])
    return n_done >= n_exp


def run_fetch(bdl: BdlClient, sink: DatabricksSink, only: list[str]) -> None:
    ensure_bdl_tables(sink)
    run_id = str(uuid.uuid4())
    print(f"\n[fetch] run_id={run_id}, budżet żądań: {bdl.max_requests or 'bez limitu'}")
    try:
        ensure_attributes(bdl, sink)
        for ds in only:
            for role in DATASET_ROLES.get(ds, []):
                spec = BDL_SPECS[role]
                if not spec.variable_ids:
                    print(f"  – {role}: brak variable_ids w BDL_SPECS (użyj --discover) – pomijam")
                    continue
                print(f"  → {role}: {len(spec.variable_ids)} zmiennych, poziom {spec.unit_level}, "
                      f"szac. ~{estimate_requests(spec)} żądań")
                for var in spec.variable_ids:
                    ensure_variable_meta(bdl, sink, var)
                    for y0 in range(spec.year_from, spec.year_to + 1, YEARS_PER_REQUEST):
                        y1 = min(y0 + YEARS_PER_REQUEST - 1, spec.year_to)
                        fetch_chunk(bdl, sink, var, spec.unit_level, y0, y1, run_id)
                print(f"    ✓ {role} pobrane (żądań w tym runie: {bdl.used})")
    except BudgetExhausted as exc:
        print(f"  ⏸  Przerwano: {exc}. Uruchom tę samą komendę ponownie – wznowi od checkpointu.")


# ═════════════════════════ BRONZE -> PLIKI W KSZTAŁCIE EKSPORTU GUS ═════════════════════════
class _Safe(dict):
    def __missing__(self, key):
        return ""


def load_bronze(sink: DatabricksSink, spec: BdlSpec) -> pd.DataFrame:
    ids = ", ".join(_lit(str(v)) for v in spec.variable_ids)
    raw = sink.read_df(RAW_T, where=f"variable_id IN ({ids}) AND unit_level = {spec.unit_level}", by="year")
    raw = raw.drop_duplicates(["variable_id", "unit_id", "year"], keep="last")  # ochrona przed dubletem po awarii
    meta = sink.read_df(VAR_T, where=f"variable_id IN ({ids})")
    attrs = sink.read_df(ATTR_T)[["attr_id", "symbol"]]
    df = raw.merge(meta, on="variable_id", how="left").merge(attrs, on="attr_id", how="left")
    flagged = df["symbol"].fillna("").str.strip().str.lower().isin(MISSING_ATTRS)
    df.loc[flagged, "val"] = np.nan
    return df


def to_long_frame(df: pd.DataFrame, spec: BdlSpec) -> pd.DataFrame:
    out = pd.DataFrame({
        "Kod": df["unit_id"], "Nazwa": df["unit_name"], "Rok": df["year"].astype(str),
        "Wartosc": df["val"], "Atrybut": df["symbol"].fillna(""), "Jednostka miary": df["measure_unit"],
    })
    for n, col in spec.dims.items():
        out[col] = df[n]
    return out


def to_wide_frame(df: pd.DataFrame, spec: BdlSpec) -> pd.DataFrame:
    pairs = df[["variable_id", "year", "n1", "n2", "n3", "measure_unit"]].drop_duplicates(["variable_id", "year"]).copy()
    pairs["_h"] = [spec.header.format_map(_Safe(n1=a or "", n2=b or "", n3=c or "", year=y, unit=u or ""))
                   for a, b, c, y, u in zip(pairs["n1"], pairs["n2"], pairs["n3"], pairs["year"], pairs["measure_unit"])]
    d = df.merge(pairs[["variable_id", "year", "_h"]], on=["variable_id", "year"])
    wide = d.pivot_table(index=["unit_id", "unit_name"], columns="_h", values="val", aggfunc="first")
    wide.columns.name = None
    return wide.reset_index().rename(columns={"unit_id": "Kod", "unit_name": "Nazwa"})


class FileSource:
    def path(self, role: str) -> str:
        return find_file(FILE_KEYWORDS[role])

    def close(self) -> None:
        pass


class BdlSource:
    """Materializuje bronze z Databricks do pliku o takim kształcie, jaki oczekuje gus_pipeline."""

    def __init__(self, sink: DatabricksSink) -> None:
        self.sink = sink
        self.tmp = tempfile.mkdtemp(prefix="gus_bdl_")

    def path(self, role: str) -> str:
        if role == "terc":
            return find_file(FILE_KEYWORDS["terc"])  # TERC zawsze z oficjalnego pliku
        spec = BDL_SPECS[role]
        if not spec_complete(self.sink, spec):
            raise SourceUnavailable(f"bronze dla '{role}' niekompletne/nieskonfigurowane (etap fetch)")
        df = load_bronze(self.sink, spec)
        if df.empty:
            raise SourceUnavailable(f"bronze dla '{role}' jest puste")
        if spec.shape == "long":
            p = os.path.join(self.tmp, f"{role}.csv")
            to_long_frame(df, spec).to_csv(p, sep=";", index=False, encoding="utf-8-sig", float_format="%.10f")
        elif spec.shape == "pivot":
            p = os.path.join(self.tmp, f"{role}.csv")
            to_wide_frame(df, spec).to_csv(p, sep=";", index=False, encoding="utf-8-sig", float_format="%.10f")
        else:  # xlsx (demografia) – wymaga openpyxl
            p = os.path.join(self.tmp, f"{role}.xlsx")
            to_wide_frame(df, spec).to_excel(p, index=False)
        return p

    def close(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)


# ═════════════════════════ SILVER (te same transformacje co w gus_pipeline) ═════════════════════════
def silver_terc(src, terc, sink):
    sink.write(terc["woj_df"], "silver_terc_woj")
    sink.write(terc["pow_df"], "silver_terc_pow")
    sink.write(terc["gmi_df"], "silver_terc_gmi")


def silver_ceny_mieszkan(src, terc, sink):
    med, r1 = process_ceny_pivot(src.path("mediana"), "mediana", terc)
    sre, r2 = process_ceny_pivot(src.path("srednia"), "srednia", terc)
    sink.write(pd.concat([med, sre], ignore_index=True), "silver_ceny_mieszkan")
    sink.write(pd.concat([r1, r2], ignore_index=True).drop_duplicates(), "ceny_m2_reszta")


def silver_wynagrodzenia(src, terc, sink):
    raw = process_long_woj(src.path("wynagrodzenia"), terc, zero_is_missing=True)
    rodzaj = _find_col(raw.columns, [r"^wynagrodzenie"], required=False)
    cols = ["teryt_woj", "nazwa_wojewodztwa", "rok", "kwartal"]
    if rodzaj:
        raw = raw.rename(columns={rodzaj: "rodzaj_wynagrodzenia"})
        cols.append("rodzaj_wynagrodzenia")
    out = raw[cols + ["wartosc"]].rename(columns={"wartosc": "wynagrodzenie_brutto_zl"})
    n = int(out["kwartal"].isna().sum())
    if n:
        print(f"  ⚠️  Wynagrodzenia: {n} wierszy bez rozpoznanego kwartału (sprawdź kolumnę 'Okres')")
    sink.write(out, "silver_wynagrodzenia")


def silver_grunty(src, terc, sink):
    raw = process_long_gmi(src.path("grunty"), terc)
    base = ["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "rok", "kwartal"]
    kat = _find_col(raw.columns, [r"^grunty"], required=False)
    if kat is None:
        excl = {"Kod", "Nazwa", "Rok", "Wartosc", "Wartość", "Jednostka miary", "Atrybut", "Kwartał", "Kwartal",
                "Okres", "nazwa_clean", "nazwa_norm", "RODZ", "teryt_woj", "teryt_gmina", "teryt_powiat", "NAZWA",
                "nazwa_gminy", "nazwa_powiatu", "wartosc", "rok", "kwartal"}
        cand = [c for c in raw.columns if c not in excl]
        kat = cand[0] if cand else None
    out = raw[base].copy()
    out["kategoria"] = raw[kat] if kat else "ogółem"
    out["jednostka"] = raw["Jednostka miary"] if "Jednostka miary" in raw.columns else "ha"
    out["powierzchnia_gruntow_ha"] = raw["wartosc"]
    sink.write(out, "silver_grunty_mieszkaniowe")


def silver_ceny_uslug(src, terc, sink):
    raw = process_long_woj(src.path("uslugi"), terc, zero_is_missing=True)
    kat = [c for c in raw.columns if "Rodzaje" in c or "Towary" in c][-1]
    cols = ["teryt_woj", "nazwa_wojewodztwa", "rok", "kwartal", kat, "wartosc"]
    if "Jednostka miary" in raw.columns:
        cols.insert(-1, "Jednostka miary")
    out = raw[cols].rename(columns={kat: "kategoria_uslugi", "wartosc": "cena_uslugi_zl",
                                    "Jednostka miary": "jednostka"})
    sink.write(out, "silver_ceny_uslug")


def silver_aktywnosc(src, terc, sink):
    sink.write(process_aktywnosc_pivot(src.path("aktywnosc"), terc), "silver_aktywnosc_ekonomiczna")


def silver_demografia(src, terc, sink):
    sink.write(process_demografia_xlsx(src.path("demografia"), terc), "silver_demografia_gminy")


SILVER_BUILDERS = {
    "terc": silver_terc, "ceny_mieszkan": silver_ceny_mieszkan, "wynagrodzenia": silver_wynagrodzenia,
    "grunty": silver_grunty, "ceny_uslug": silver_ceny_uslug, "aktywnosc": silver_aktywnosc,
    "demografia": silver_demografia,
}


def run_silver(sink: DatabricksSink, src, only: list[str]) -> None:
    print("\n[silver]")
    terc = build_silver_terc(find_file(FILE_KEYWORDS["terc"]))
    for ds in only:
        print(f"→ {ds}")
        try:
            SILVER_BUILDERS[ds](src, terc, sink)
        except (FileNotFoundError, SourceUnavailable) as exc:
            print(f"  ⏭  pomijam {ds}: {exc}")


# ═════════════════════════ ROCZNE -> KWARTALNE ═════════════════════════
def run_quarterly(sink: DatabricksSink, only: list[str]) -> None:
    print("\n[quarterly] interpolacja roczne -> kwartalne")
    uslugi_keys = ["teryt_woj", "nazwa_wojewodztwa", "kategoria_uslugi"]
    if sink.exists("silver_ceny_uslug") and "jednostka" in [c for c, _ in sink.describe("silver_ceny_uslug")]:
        uslugi_keys.append("jednostka")
    specs = [
        dict(ds="ceny_mieszkan", src="silver_ceny_mieszkan", dst="silver_ceny_mieszkan_kw",
             method="smooth", agg="mean",
             keys=["teryt_powiat", "nazwa_powiatu", "rynek", "powierzchnia", "typ_miary"],
             value="cena_m2_zl", min_val=1.0, log_space=True),               # ← nowe
        dict(ds="ceny_uslug", src="silver_ceny_uslug", dst="silver_ceny_uslug_kw",
             method="smooth", agg="mean",
             keys=uslugi_keys, value="cena_uslugi_zl",
             min_val=0.01, log_space=True),                                   # ← nowe
        dict(ds="demografia", src="silver_demografia_gminy", dst="silver_demografia_gminy_kw",
             method="smooth", agg="sum",
             keys=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu"],
             value="zmiana_ludnosci_na_1000", min_val=None, log_space=False),
        dict(ds="grunty", src="silver_grunty_mieszkaniowe", dst="silver_grunty_mieszkaniowe_kw",
             method="stock",
             keys=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "kategoria"],
             value="powierzchnia_gruntow_ha"),
    ]
    for s in specs:
        if s["ds"] not in only:
            continue
        if not sink.exists(s["src"]):
            print(f"  ⏭  {s['src']} nie istnieje – pomijam")
            continue
        annual = sink.read_df(s["src"], by="rok")
        if annual.empty:
            print(f"  ⚠️  {s['src']} pusta – pomijam")
            continue
        if s["method"] == "smooth":
            q = disaggregate_smooth(
                annual, s["keys"], s["value"],
                agg=s["agg"],
                min_val=s.get("min_val"),
                log_space=s.get("log_space", False),
            )
            err = check_aggregate_preserved(q, annual, s["keys"], s["value"], s["agg"])
            print(f"  {s['src']}: max |agregat_kwartałów − roczna| = {err:.2e}")
        else:
            q = disaggregate_stock(annual, s["keys"], s["value"])
        sink.write(q, s["dst"])


# ═════════════════════════ CLI ═════════════════════════
def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="GUS -> Databricks (pliki lub API BDL)")
    ap.add_argument("--config-file", default=".databrickscfg")
    ap.add_argument("--profile", default="DEFAULT")
    ap.add_argument("--warehouse-id", default=None)
    ap.add_argument("--catalog", default="main")
    ap.add_argument("--schema", default="gus")
    ap.add_argument("--source", choices=["files", "api"], default="files")
    ap.add_argument("--only", default=None, help=f"lista datasetów po przecinku: {','.join(ALL_DATASETS)}")
    ap.add_argument("--stage", nargs="+", choices=["fetch", "silver", "quarterly"], default=None)
    ap.add_argument("--max-requests", type=int, default=None, help="budżet żądań do BDL na jedno uruchomienie")
    ap.add_argument("--delay-seconds", type=float, default=0.3)
    ap.add_argument("--client-id", default=os.environ.get("BDL_CLIENT_ID"), help="X-ClientId BDL (wyższe limity)")
    ap.add_argument("--discover", default=None, help="szukaj zmiennych BDL po nazwie i wyjdź")
    ap.add_argument("--runner", choices=("local", "prefect"), default="local")
    return ap.parse_args()


def run_local_pipeline(args: argparse.Namespace) -> None:
    bdl = BdlClient(client_id=args.client_id, max_requests=args.max_requests, delay=args.delay_seconds)
    if args.discover:
        discover(bdl, args.discover)
        return

    only = [d.strip() for d in args.only.split(",")] if args.only else list(ALL_DATASETS)
    bad = [d for d in only if d not in ALL_DATASETS]
    if bad:
        raise SystemExit(f"Nieznane datasety: {bad}. Dozwolone: {ALL_DATASETS}")
    stages = args.stage or (["fetch", "silver", "quarterly"] if args.source == "api" else ["silver", "quarterly"])
    if "fetch" in stages and args.source != "api":
        raise SystemExit("Etap fetch wymaga --source api")

    cfg = resolve_databricks_config_path(args.config_file)
    client = WorkspaceClient(config_file=str(cfg), profile=args.profile)
    print(f"Połączono jako: {client.current_user.me().user_name}")
    wh = choose_warehouse_id(client, args.warehouse_id)
    ensure_warehouse_running(client, wh)
    ex = DatabricksSqlExecutor(client=client, warehouse_id=wh, catalog=args.catalog, schema=args.schema)
    ex.catalog, ex.schema = resolve_catalog_and_schema(ex, args.catalog, args.schema)
    ex.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(ex.catalog)}.{quote_ident(ex.schema)}")
    print(f"Zapis do: {ex.catalog}.{ex.schema} | źródło: {args.source} | etapy: {stages} | datasety: {only}")
    sink = DatabricksSink(ex,chunk_rows=10000)

    if "fetch" in stages:
        run_fetch(bdl, sink, only)
    if "silver" in stages:
        src = BdlSource(sink) if args.source == "api" else FileSource()
        try:
            run_silver(sink, src, only)
        finally:
            src.close()
    if "quarterly" in stages:
        run_quarterly(sink, only)

    print("\nStan schematu:")
    for row in sink.query(f"SHOW TABLES IN {quote_ident(ex.catalog)}.{quote_ident(ex.schema)}"):
        name = row[1]
        if name.startswith(("silver_", "gus_", "ceny_m2")):
            cnt = int(sink.query(f"SELECT COUNT(*) FROM {sink.fq(name)}")[0][0])
            print(f"  - {name:<36} | wierszy: {cnt:,}{'   ⚠️  PUSTA' if cnt == 0 else ''}")


def run_prefect_pipeline(args: argparse.Namespace) -> None:
    from gus_prefect import gus_databricks_flow
    gus_databricks_flow(vars(args))


def main() -> None:
    args = parse_args()
    if args.runner == "prefect":
        run_prefect_pipeline(args)
    else:
        run_local_pipeline(args)


if __name__ == "__main__":
    main()