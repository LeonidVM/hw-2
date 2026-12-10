"""Извлечение полного среза из GBIF Occurrence Search API."""
from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

from . import settings

log = logging.getLogger(__name__)

# Поля, которые сохраняем в landing/raw (из ~160 полей GBIF).
# Персональные поля (recordedBy, identifiedBy, rightsHolder, авторы фото) НЕ сохраняем:
# пакеты лежат в публичном репозитории.
FIELDS = (
    "key", "datasetKey", "datasetName", "datasetTitle", "institutionCode",
    "basisOfRecord", "occurrenceStatus", "taxonKey", "speciesKey",
    "species", "scientificName", "acceptedScientificName", "genus", "family", "taxonRank",
    "iucnRedListCategory", "eventDate", "year", "month", "day",
    "decimalLatitude", "decimalLongitude", "coordinateUncertaintyInMeters",
    "countryCode", "stateProvince", "license", "issues", "lastInterpreted",
)


class SnapshotError(RuntimeError):
    """Срез получить не удалось или он неполный."""


def slim_record(record: dict) -> dict:
    """Оставляем нужные поля; из media — только тип (без ссылок и имён авторов)."""
    out = {k: record[k] for k in FIELDS if k in record}
    media = record.get("media")
    if isinstance(media, list):
        out["media"] = [{"type": m.get("type")} for m in media if isinstance(m, dict)]
    return out


class GbifClient:
    def __init__(self, base_url: str = settings.GBIF_API_URL, timeout: int = settings.API_TIMEOUT,
                 max_retries: int = settings.API_MAX_RETRIES):
        self.url = f"{base_url}/occurrence/search"
        self.timeout = timeout
        self.max_retries = max_retries
        self.headers = {"User-Agent": "de-course-hw2-etl/1.0"}

    def search_page(self, params: dict, offset: int, limit: int) -> dict:
        """Одна страница с повторами: сеть / 429 / 5xx — повторяем, прочие 4xx — сразу ошибка."""
        query = {**params, "offset": offset, "limit": limit}
        for attempt in range(1, self.max_retries + 1):
            try:
                resp = requests.get(self.url, params=query, timeout=self.timeout, headers=self.headers)
            except (requests.ConnectionError, requests.Timeout) as exc:
                reason, wait = f"сетевая ошибка {type(exc).__name__}", 2 ** attempt
            else:
                if resp.status_code == 200:
                    try:
                        return resp.json()
                    except ValueError as exc:
                        raise SnapshotError(f"GBIF вернул не JSON (offset={offset}): {resp.text[:200]!r}") from exc
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = resp.headers.get("Retry-After", "")
                    reason = f"HTTP {resp.status_code}"
                    wait = min(int(retry_after), 120) if retry_after.isdigit() else 2 ** attempt
                else:
                    raise SnapshotError(f"GBIF вернул HTTP {resp.status_code} (offset={offset}): {resp.text[:200]!r}")
            if attempt < self.max_retries:
                log.warning("offset=%d: попытка %d/%d не удалась (%s), повтор через %d с",
                            offset, attempt, self.max_retries, reason, wait)
                time.sleep(wait)
        raise SnapshotError(f"offset={offset}: не удалось получить страницу за {self.max_retries} попыток")


def fetch_snapshot(client: GbifClient, params: dict, page_size: int = settings.PAGE_SIZE,
                   workers: int = settings.API_WORKERS) -> tuple[list[dict], int]:
    """Полный срез: первая страница даёт count, остальные качаем параллельно."""
    first = client.search_page(params, 0, page_size)
    total = int(first.get("count") or 0)
    if total >= settings.GBIF_MAX_OFFSET:
        raise SnapshotError(f"Срез {total} записей больше предела search API ({settings.GBIF_MAX_OFFSET})")

    pages = {0: first.get("results") or []}
    offsets = list(range(page_size, total, page_size))
    log.info("GBIF: в срезе %d записей -> %d страниц, потоков %d", total, len(offsets) + 1, workers)

    if offsets:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(client.search_page, params, off, page_size): off for off in offsets}
            for done, future in enumerate(as_completed(futures), start=2):
                off = futures[future]
                pages[off] = future.result().get("results") or []
                log.info("Страница offset=%d: %d записей (%d/%d)", off, len(pages[off]), done, len(offsets) + 1)

    records = [slim_record(r) for off in sorted(pages) for r in pages[off]]
    unique_keys = len({r.get("key") for r in records if r.get("key") is not None})
    log.info("Получено %d записей, уникальных ключей %d (API заявил %d)", len(records), unique_keys, total)

    # Пакет — полный срез: если записей не хватает, недостающие ложно «удалятся» в ODS.
    if total and unique_keys < total * 0.995:
        raise SnapshotError(
            f"Неполный срез: {unique_keys} уникальных ключей из {total}. "
            "Такой пакет дал бы ложные удаления — прерываю."
        )
    return records, total
