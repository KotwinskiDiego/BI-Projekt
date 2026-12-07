import os
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

BASE = Path(__file__).resolve().parent.parent
DANE = BASE / "dane"
SLOWNIKI = DANE / "slowniki"
STATYSTYKI = DANE / "statystyki"
BRONZE = BASE / "bronze_data"
SILVER = BASE / "silver_data"
QUARANTINE = BASE / "kwarantanna"
CONTROL = BASE / "kontrola"
PREFECT_HOME = BASE / ".prefect"

for path in (SLOWNIKI, STATYSTYKI, BRONZE, SILVER, QUARANTINE, CONTROL, PREFECT_HOME):
    path.mkdir(parents=True, exist_ok=True)


def get_secret(key: str, default: Optional[str] = None) -> Optional[str]:
    """Pobiera sekret z .env lub ze zmiennych środowiskowych."""
    return os.getenv(key, default)
