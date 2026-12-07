
import os
import json
import time
import requests

from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

API_KEY = os.getenv("GUS_API_KEY")
BASE_URL = "https://bdl.stat.gov.pl/api/v1"

KATALOG = Path("dane")
SLOWNIKI = KATALOG / "slowniki"
STATYSTYKI = KATALOG / "statystyki"

SLOWNIKI.mkdir(parents=True, exist_ok=True)
STATYSTYKI.mkdir(parents=True, exist_ok=True)

if not API_KEY:
    raise ValueError("Brak klucza GUS_API_KEY w pliku .env")

sesja = requests.Session()

sesja.headers.update({
    "X-ClientId": API_KEY,
    "Accept": "application/json"})


def pobierz(endpoint, params=None):
    """Wysyła zapytanie GET do API GUS."""

    url = f"{BASE_URL}/{endpoint}"

    try:
        odpowiedz = sesja.get(
            url,
            params=params,
            timeout=30)

        odpowiedz.raise_for_status()

        dane = odpowiedz.json()

        if not isinstance(dane, (dict, list)):
            raise ValueError("Nieoczekiwany format odpowiedzi JSON")

        print(f"OK: {odpowiedz.url}")

        return dane

    except requests.exceptions.HTTPError as blad:
        print(f"Błąd HTTP: {blad}")
        print(odpowiedz.text[:1000])

    except requests.exceptions.RequestException as blad:
        print(f"Błąd połączenia: {blad}")

    except ValueError as blad:
        print(f"Błąd danych: {blad}")

    return None


def zapisz_json(dane, sciezka):
    """Zapisuje otrzymany JSON do pliku."""

    if dane is None:
        print(f"Brak danych do zapisu: {sciezka}")
        return

    with open(sciezka, "w", encoding="utf-8") as plik:
        json.dump(
            dane,
            plik,
            ensure_ascii=False,
            indent=4)

    print(f"Zapisano: {sciezka}")


def pobierz_slowniki():

    endpointy = {
        "agregaty": "aggregates",
        "zmienne": "variables",
        "jednostki": "units"}

    for nazwa, endpoint in endpointy.items():

        dane = pobierz(
            endpoint,
            params={"format": "json"})

        zapisz_json(
            dane,
            SLOWNIKI / f"{nazwa}.json")

        time.sleep(0.2)


def pobierz_statystyki(jednostki, zmienne):

    for nazwa, unit_id in jednostki.items():

        print(f"\nPobieranie jednostki: {nazwa}")

        params = [("format", "json")]

        for var_id in zmienne:
            params.append(("var-id", str(var_id)))

        dane = pobierz(
            f"data/by-unit/{unit_id}",
            params=params)

        zapisz_json(dane,
            STATYSTYKI / f"{nazwa}.json")

        time.sleep(0.2)


if __name__ == "__main__":

    # Przykładowa jednostka i zmienne.
    # Docelowo wstawimy tu wybrane identyfikatory.
    JEDNOSTKI = {
        "jednostka_testowa": "023200000000"}

    ZMIENNE = [
        3643,
        2137]

    print("POBIERANIE SŁOWNIKÓW")

    pobierz_slowniki()

    print("\nPOBIERANIE STATYSTYK")
    pobierz_statystyki(JEDNOSTKI,ZMIENNE)

    print("\nKoniec programu.")
import schedule
schedule.every().monday.at("08:00").do(pobierz)