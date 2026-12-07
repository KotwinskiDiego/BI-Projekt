from pathlib import Path
import duckdb
import pytest
import great_expectations as gx
import great_expectations.expectations as gxe

DB_PATH = str(Path(__file__).resolve().parent / "hurtownia.duckdb")

TABLE_NAMES = [
    "silver_terc_woj",
    "silver_terc_pow",
    "silver_terc_gmi",
    "silver_ceny_mieszkan",
    "silver_ceny_mieszkan_kw",
    "silver_wynagrodzenia",
    "silver_zasoby_mieszkan",
    "silver_grunty_mieszkaniowe",
    "silver_ceny_uslug",
    "silver_ceny_uslug_kw",
    "silver_aktywnosc_ekonomiczna",
    "silver_demografia_gminy",
    "silver_demografia_gminy_kw",
    "ceny_m2_reszta",
]


def add_not_null_and_not_blank(suite: gx.ExpectationSuite, not_null_cols: list[str], non_blank_str_cols: list[str]):
    for col in not_null_cols:
        suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column=col))
    for col in non_blank_str_cols:
        suite.add_expectation(
            gxe.ExpectColumnValuesToNotMatchRegex(column=col, regex=r"^\s*$")
        )


def build_suites(
    context: gx.AbstractDataContext,
    valid_woj: list[str],
    valid_pow: list[str],
    valid_gmi: list[str],
) -> dict[str, gx.ExpectationSuite]:
    suites: dict[str, gx.ExpectationSuite] = {}

    # 1. Słowniki TERC
    s_woj = context.suites.add(gx.ExpectationSuite(name="silver_terc_woj_suite"))
    s_woj.add_expectation(gxe.ExpectTableRowCountToEqual(value=16))
    s_woj.add_expectation(gxe.ExpectTableColumnsToMatchSet(column_set=["teryt_woj", "nazwa_wojewodztwa"]))
    add_not_null_and_not_blank(s_woj, ["teryt_woj", "nazwa_wojewodztwa"], ["teryt_woj", "nazwa_wojewodztwa"])
    s_woj.add_expectation(gxe.ExpectColumnValuesToMatchRegex(column="teryt_woj", regex=r"^\d{2}$"))
    s_woj.add_expectation(gxe.ExpectColumnValuesToBeUnique(column="teryt_woj"))
    suites["silver_terc_woj"] = s_woj

    s_pow = context.suites.add(gx.ExpectationSuite(name="silver_terc_pow_suite"))
    s_pow.add_expectation(gxe.ExpectTableRowCountToEqual(value=380))
    s_pow.add_expectation(gxe.ExpectTableColumnsToMatchSet(column_set=["teryt_powiat", "teryt_woj", "nazwa_powiatu"]))
    add_not_null_and_not_blank(s_pow, ["teryt_powiat", "teryt_woj", "nazwa_powiatu"], ["teryt_powiat", "teryt_woj", "nazwa_powiatu"])
    s_pow.add_expectation(gxe.ExpectColumnValuesToMatchRegex(column="teryt_powiat", regex=r"^\d{4}$"))
    s_pow.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_woj", value_set=valid_woj))
    s_pow.add_expectation(gxe.ExpectColumnValuesToBeUnique(column="teryt_powiat"))
    suites["silver_terc_pow"] = s_pow

    s_gmi = context.suites.add(gx.ExpectationSuite(name="silver_terc_gmi_suite"))
    s_gmi.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=3000))
    s_gmi.add_expectation(gxe.ExpectTableColumnsToMatchSet(column_set=["teryt_gmina", "teryt_powiat", "nazwa_gminy"]))
    add_not_null_and_not_blank(s_gmi, ["teryt_gmina", "teryt_powiat", "nazwa_gminy"], ["teryt_gmina", "teryt_powiat", "nazwa_gminy"])
    s_gmi.add_expectation(gxe.ExpectColumnValuesToMatchRegex(column="teryt_gmina", regex=r"^\d{7}$"))
    s_gmi.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_powiat", value_set=valid_pow))
    s_gmi.add_expectation(gxe.ExpectColumnValuesToBeUnique(column="teryt_gmina"))
    suites["silver_terc_gmi"] = s_gmi

    # 2. Ceny mieszkań (Powiaty, dane roczne)
    s_ceny = context.suites.add(gx.ExpectationSuite(name="silver_ceny_mieszkan_suite"))
    s_ceny.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_ceny.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=["teryt_powiat", "nazwa_powiatu", "rok", "kwartal", "rynek", "powierzchnia", "typ_miary", "cena_m2_zl"]
    ))
    add_not_null_and_not_blank(
        s_ceny,
        not_null_cols=["teryt_powiat", "nazwa_powiatu", "rok", "rynek", "powierzchnia", "typ_miary", "cena_m2_zl"],
        non_blank_str_cols=["teryt_powiat", "nazwa_powiatu", "rynek", "powierzchnia", "typ_miary"],
    )
    s_ceny.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_powiat", value_set=valid_pow))
    s_ceny.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_ceny.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="kwartal", min_value=1, max_value=4))
    s_ceny.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="rynek", value_set=["rynek pierwotny", "rynek wtórny"]))
    s_ceny.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="typ_miary", value_set=["mediana", "srednia"]))
    s_ceny.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="cena_m2_zl", min_value=0, strict_min=True))
    s_ceny.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_powiat", "rok", "kwartal", "rynek", "powierzchnia", "typ_miary"],
        ignore_row_if="never",
    ))
    suites["silver_ceny_mieszkan"] = s_ceny

    # 2b. Ceny mieszkań interpolowane kwartalnie (Powiaty)
    s_ceny_kw = context.suites.add(gx.ExpectationSuite(name="silver_ceny_mieszkan_kw_suite"))
    s_ceny_kw.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_ceny_kw.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=[
            "teryt_powiat", "nazwa_powiatu", "rynek", "powierzchnia", "typ_miary",
            "rok", "kwartal", "cena_m2_zl", "okres", "czy_interpolowane",
        ]
    ))
    add_not_null_and_not_blank(
        s_ceny_kw,
        not_null_cols=[
            "teryt_powiat", "nazwa_powiatu", "rynek", "powierzchnia", "typ_miary",
            "rok", "kwartal", "cena_m2_zl", "okres", "czy_interpolowane",
        ],
        non_blank_str_cols=["teryt_powiat", "nazwa_powiatu", "rynek", "powierzchnia", "typ_miary", "okres"],
    )
    s_ceny_kw.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_powiat", value_set=valid_pow))
    s_ceny_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_ceny_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="kwartal", min_value=1, max_value=4))
    s_ceny_kw.add_expectation(gxe.ExpectColumnValuesToMatchRegex(column="okres", regex=r"^\d{4}Q[1-4]$"))
    s_ceny_kw.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="rynek", value_set=["rynek pierwotny", "rynek wtórny"]))
    s_ceny_kw.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="typ_miary", value_set=["mediana", "srednia"]))
    s_ceny_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="cena_m2_zl", min_value=0, strict_min=True))
    s_ceny_kw.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_powiat", "rok", "kwartal", "rynek", "powierzchnia", "typ_miary"],
        ignore_row_if="never",
    ))
    suites["silver_ceny_mieszkan_kw"] = s_ceny_kw

    # 3. Wynagrodzenia (Województwa)
    s_wyn = context.suites.add(gx.ExpectationSuite(name="silver_wynagrodzenia_suite"))
    s_wyn.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_wyn.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=["teryt_woj", "nazwa_wojewodztwa", "rok", "kwartal", "rodzaj_wynagrodzenia", "wynagrodzenie_brutto_zl"]
    ))
    add_not_null_and_not_blank(
        s_wyn,
        not_null_cols=["teryt_woj", "nazwa_wojewodztwa", "rok", "rodzaj_wynagrodzenia", "wynagrodzenie_brutto_zl"],
        non_blank_str_cols=["teryt_woj", "nazwa_wojewodztwa", "rodzaj_wynagrodzenia"],
    )
    s_wyn.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_woj", value_set=valid_woj))
    s_wyn.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_wyn.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="kwartal", min_value=1, max_value=4))
    s_wyn.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="wynagrodzenie_brutto_zl", min_value=0, strict_min=True))
    s_wyn.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_woj", "rok", "kwartal", "rodzaj_wynagrodzenia"],
        ignore_row_if="never",
    ))
    suites["silver_wynagrodzenia"] = s_wyn

    # 4. Zasoby mieszkaniowe (Gminy)
    s_zas = context.suites.add(gx.ExpectationSuite(name="silver_zasoby_mieszkan_suite"))
    s_zas.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_zas.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "rok", "kwartal", "kategoria", "liczba_mieszkan"]
    ))
    add_not_null_and_not_blank(
        s_zas,
        not_null_cols=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "rok", "kategoria", "liczba_mieszkan"],
        non_blank_str_cols=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "kategoria"],
    )
    s_zas.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_gmina", value_set=valid_gmi))
    s_zas.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_powiat", value_set=valid_pow))
    s_zas.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_zas.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="liczba_mieszkan", min_value=0))
    s_zas.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_gmina", "rok", "kategoria"],
        ignore_row_if="never",
    ))
    suites["silver_zasoby_mieszkan"] = s_zas

    # 4b. Grunty pod budownictwo mieszkaniowe (Gminy)
    s_grunty = context.suites.add(gx.ExpectationSuite(name="silver_grunty_mieszkaniowe_suite"))
    s_grunty.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_grunty.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=[
            "teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu",
            "rok", "kwartal", "kategoria", "jednostka", "powierzchnia_gruntow_ha",
        ]
    ))
    add_not_null_and_not_blank(
        s_grunty,
        not_null_cols=[
            "teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu",
            "rok", "kategoria", "jednostka", "powierzchnia_gruntow_ha",
        ],
        non_blank_str_cols=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "kategoria", "jednostka"],
    )
    s_grunty.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_gmina", value_set=valid_gmi))
    s_grunty.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_powiat", value_set=valid_pow))
    s_grunty.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_grunty.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="powierzchnia_gruntow_ha", min_value=0))
    s_grunty.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_gmina", "rok", "kategoria"],
        ignore_row_if="never",
    ))
    suites["silver_grunty_mieszkaniowe"] = s_grunty

    # 5. Ceny usług mieszkaniowych (Województwa, dane roczne)
    s_usl = context.suites.add(gx.ExpectationSuite(name="silver_ceny_uslug_suite"))
    s_usl.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_usl.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=["teryt_woj", "nazwa_wojewodztwa", "rok", "kwartal", "kategoria_uslugi", "jednostka", "cena_uslugi_zl"]
    ))
    add_not_null_and_not_blank(
        s_usl,
        not_null_cols=["teryt_woj", "nazwa_wojewodztwa", "rok", "kategoria_uslugi", "jednostka", "cena_uslugi_zl"],
        non_blank_str_cols=["teryt_woj", "nazwa_wojewodztwa", "kategoria_uslugi", "jednostka"],
    )
    s_usl.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_woj", value_set=valid_woj))
    s_usl.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_usl.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="kwartal", min_value=1, max_value=4))
    s_usl.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="cena_uslugi_zl", min_value=0, strict_min=True))
    s_usl.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_woj", "rok", "kwartal", "kategoria_uslugi"],
        ignore_row_if="never",
    ))
    suites["silver_ceny_uslug"] = s_usl

    # 5b. Ceny usług interpolowane kwartalnie (Województwa)
    s_usl_kw = context.suites.add(gx.ExpectationSuite(name="silver_ceny_uslug_kw_suite"))
    s_usl_kw.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_usl_kw.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=[
            "teryt_woj", "nazwa_wojewodztwa", "kategoria_uslugi", "jednostka",
            "rok", "kwartal", "cena_uslugi_zl", "okres", "czy_interpolowane",
        ]
    ))
    add_not_null_and_not_blank(
        s_usl_kw,
        not_null_cols=[
            "teryt_woj", "nazwa_wojewodztwa", "kategoria_uslugi", "jednostka",
            "rok", "kwartal", "cena_uslugi_zl", "okres", "czy_interpolowane",
        ],
        non_blank_str_cols=["teryt_woj", "nazwa_wojewodztwa", "kategoria_uslugi", "jednostka", "okres"],
    )
    s_usl_kw.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_woj", value_set=valid_woj))
    s_usl_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_usl_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="kwartal", min_value=1, max_value=4))
    s_usl_kw.add_expectation(gxe.ExpectColumnValuesToMatchRegex(column="okres", regex=r"^\d{4}Q[1-4]$"))
    s_usl_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="cena_uslugi_zl", min_value=0, strict_min=True))
    s_usl_kw.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_woj", "rok", "kwartal", "kategoria_uslugi"],
        ignore_row_if="never",
    ))
    suites["silver_ceny_uslug_kw"] = s_usl_kw

    # 6. Aktywność ekonomiczna (Województwa, kwartalna)
    s_akt = context.suites.add(gx.ExpectationSuite(name="silver_aktywnosc_ekonomiczna_suite"))
    s_akt.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_akt.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=["teryt_woj", "nazwa_wojewodztwa", "rok", "kwartal", "wskaznik", "miara", "obszar", "jednostka", "wartosc"]
    ))
    add_not_null_and_not_blank(
        s_akt,
        not_null_cols=["teryt_woj", "nazwa_wojewodztwa", "rok", "kwartal", "wskaznik", "miara", "obszar", "jednostka", "wartosc"],
        non_blank_str_cols=["teryt_woj", "nazwa_wojewodztwa", "wskaznik", "miara", "obszar", "jednostka"],
    )
    s_akt.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_woj", value_set=valid_woj))
    s_akt.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_akt.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="kwartal", min_value=1, max_value=4))
    s_akt.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_woj", "rok", "kwartal", "wskaznik"],
        ignore_row_if="never",
    ))
    suites["silver_aktywnosc_ekonomiczna"] = s_akt

    # 7. Demografia gmin (Gminy, dane roczne)
    s_dem = context.suites.add(gx.ExpectationSuite(name="silver_demografia_gminy_suite"))
    s_dem.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_dem.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "rok", "kwartal", "zmiana_ludnosci_na_1000"]
    ))
    add_not_null_and_not_blank(
        s_dem,
        not_null_cols=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "rok", "zmiana_ludnosci_na_1000"],
        non_blank_str_cols=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu"],
    )
    s_dem.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_gmina", value_set=valid_gmi))
    s_dem.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_powiat", value_set=valid_pow))
    s_dem.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_dem.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="zmiana_ludnosci_na_1000", min_value=-1000, max_value=1000))
    s_dem.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_gmina", "rok"],
        ignore_row_if="never",
    ))
    suites["silver_demografia_gminy"] = s_dem

    # 7b. Demografia gmin interpolowana kwartalnie (Gminy)
    s_dem_kw = context.suites.add(gx.ExpectationSuite(name="silver_demografia_gminy_kw_suite"))
    s_dem_kw.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_dem_kw.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=[
            "teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu",
            "rok", "kwartal", "zmiana_ludnosci_na_1000", "okres", "czy_interpolowane",
        ]
    ))
    add_not_null_and_not_blank(
        s_dem_kw,
        not_null_cols=[
            "teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu",
            "rok", "kwartal", "zmiana_ludnosci_na_1000", "okres", "czy_interpolowane",
        ],
        non_blank_str_cols=["teryt_gmina", "nazwa_gminy", "teryt_powiat", "nazwa_powiatu", "okres"],
    )
    s_dem_kw.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_gmina", value_set=valid_gmi))
    s_dem_kw.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="teryt_powiat", value_set=valid_pow))
    s_dem_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="rok", min_value=1995, max_value=2026))
    s_dem_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="kwartal", min_value=1, max_value=4))
    s_dem_kw.add_expectation(gxe.ExpectColumnValuesToMatchRegex(column="okres", regex=r"^\d{4}Q[1-4]$"))
    s_dem_kw.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="zmiana_ludnosci_na_1000", min_value=-1000, max_value=1000))
    s_dem_kw.add_expectation(gxe.ExpectCompoundColumnsToBeUnique(
        column_list=["teryt_gmina", "rok", "kwartal"],
        ignore_row_if="never",
    ))
    suites["silver_demografia_gminy_kw"] = s_dem_kw

    # 8. Agregaty wyższego rzędu z cen m2
    s_reszta = context.suites.add(gx.ExpectationSuite(name="ceny_m2_reszta_suite"))
    s_reszta.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    s_reszta.add_expectation(gxe.ExpectTableColumnsToMatchSet(
        column_set=["kod_raw", "Nazwa", "rok", "kwartal", "rynek", "powierzchnia", "typ_miary", "cena_m2_zl"]
    ))
    add_not_null_and_not_blank(s_reszta, ["kod_raw", "Nazwa", "rok", "cena_m2_zl"], ["kod_raw", "Nazwa"])
    s_reszta.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="cena_m2_zl", min_value=0, strict_min=True))
    suites["ceny_m2_reszta"] = s_reszta

    return suites


@pytest.fixture(scope="module")
def gx_env():
    con = duckdb.connect(DB_PATH, read_only=True)
    tables = {name: con.execute(f"SELECT * FROM {name}").fetchdf() for name in TABLE_NAMES}
    con.close()

    valid_woj = tables["silver_terc_woj"]["teryt_woj"].dropna().unique().tolist()
    valid_pow = tables["silver_terc_pow"]["teryt_powiat"].dropna().unique().tolist()
    valid_gmi = tables["silver_terc_gmi"]["teryt_gmina"].dropna().unique().tolist()

    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_pandas(name="duckdb_silver_source")
    suites = build_suites(context, valid_woj, valid_pow, valid_gmi)
    return tables, data_source, suites


@pytest.mark.parametrize("table_name", TABLE_NAMES)
def test_silver_table(gx_env, table_name):
    tables, data_source, suites = gx_env
    df = tables[table_name]
    suite = suites[table_name]

    asset = data_source.add_dataframe_asset(name=f"{table_name}_asset")
    batch_def = asset.add_batch_definition_whole_dataframe(name=f"{table_name}_batch")
    batch = batch_def.get_batch(batch_parameters={"dataframe": df})
    result = batch.validate(suite)

    failed_details = []
    for res in result.results:
        if not res.success:
            exp_type = res.expectation_config.type
            col = res.expectation_config.kwargs.get("column") or res.expectation_config.kwargs.get("column_list")
            unexpected = res.result.get("unexpected_count", "?")
            sample = res.result.get("partial_unexpected_list", [])[:5]
            failed_details.append(f"  - {exp_type} (kolumna: {col}) -> błędnych: {unexpected}, próbka: {sample}")

    assert result.success, f"Tabela '{table_name}' nie przeszła walidacji GX:\n" + "\n".join(failed_details)


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))