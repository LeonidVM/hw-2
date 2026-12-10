"""Настройки из переменных окружения (.env -> docker-compose -> контейнер)."""
import os
from pathlib import Path

PROJECT_DIR = Path(os.getenv("PROJECT_DIR", "/opt/airflow"))
LANDING_DIR = PROJECT_DIR / "data" / "landing"
SQL_DIR = PROJECT_DIR / "sql"

GBIF_API_URL = os.getenv("GBIF_API_URL", "https://api.gbif.org/v1").rstrip("/")
GBIF_TAXON_KEY = os.getenv("GBIF_TAXON_KEY", "9703")   # семейство Felidae
GBIF_COUNTRY = os.getenv("GBIF_COUNTRY", "RU")
API_TIMEOUT = int(os.getenv("API_TIMEOUT", "60"))
API_MAX_RETRIES = int(os.getenv("API_MAX_RETRIES", "4"))
API_WORKERS = int(os.getenv("API_WORKERS", "4"))
PAGE_SIZE = 300                # максимум GBIF search API
GBIF_MAX_OFFSET = 100_000      # глубже search API не пагинирует

DWH_CONN_ID = "dwh_postgres"   # Airflow Connection из AIRFLOW_CONN_DWH_POSTGRES


def slice_params() -> dict:
    """Параметры среза GBIF. Каждый пакет — полный срез с этими параметрами."""
    return {
        "taxonKey": GBIF_TAXON_KEY,
        "country": GBIF_COUNTRY,
        "hasCoordinate": "true",
        "occurrenceStatus": "PRESENT",
    }


def slice_label() -> str:
    return "&".join(f"{k}={v}" for k, v in slice_params().items())
