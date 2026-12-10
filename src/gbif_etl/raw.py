"""Загрузка пакета в raw.gbif_occurrence (JSONB как есть)."""
from __future__ import annotations

import json
import logging

from psycopg2.extras import execute_values

log = logging.getLogger(__name__)


def load_batch(conn, batch_id: str, records: list[dict]) -> dict:
    """Идемпотентно: строки пакета удаляются и вставляются заново (DELETE + INSERT по batch_id)."""
    by_key: dict[int, dict] = {}
    without_key = 0
    for rec in records:
        try:
            key = int(rec.get("key"))
        except (TypeError, ValueError):
            without_key += 1
            continue
        by_key[key] = rec  # дубль ключа внутри пакета: остаётся последняя версия
    duplicates = len(records) - without_key - len(by_key)

    with conn.cursor() as cur:
        cur.execute("DELETE FROM raw.gbif_occurrence WHERE batch_id = %s", (batch_id,))
        replaced = cur.rowcount
        execute_values(
            cur,
            "INSERT INTO raw.gbif_occurrence (batch_id, occurrence_key, payload) VALUES %s",
            [(batch_id, key, json.dumps(rec, ensure_ascii=False)) for key, rec in by_key.items()],
            template="(%s, %s, %s::jsonb)",
            page_size=1000,
        )

    if replaced:
        log.info("Пакет %s уже был в raw (%d строк) — строки заменены, а не добавлены", batch_id, replaced)
    if duplicates:
        log.warning("В пакете %d дублей ключа — оставлена последняя версия", duplicates)
    if without_key:
        log.warning("В пакете %d записей без key — пропущены", without_key)
    return {"raw_rows": len(by_key), "raw_duplicates": duplicates,
            "raw_without_key": without_key, "raw_replaced": replaced}
