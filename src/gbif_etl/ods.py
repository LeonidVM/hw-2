"""Инкрементальное применение пакета raw -> ods (шаги из sql/ods_merge.sql)."""
from __future__ import annotations

import logging
import re
from pathlib import Path

log = logging.getLogger(__name__)
STEP_RE = re.compile(r"^--\s*@step\s+(\w+)\s*$", re.MULTILINE)


def load_steps(path: Path) -> list[tuple[str, str]]:
    """Делит файл на шаги по маркерам '-- @step <имя>'; текст до первого маркера — комментарий."""
    text = Path(path).read_text(encoding="utf-8")
    parts = STEP_RE.split(text)
    # parts = [преамбула, имя1, sql1, имя2, sql2, ...]
    return [(parts[i], parts[i + 1].strip()) for i in range(1, len(parts), 2)]


def merge_batch(conn, batch_id: str, batch_ts: str, sql_path: Path) -> dict:
    params = {"batch_id": batch_id, "batch_ts": batch_ts}
    rowcounts: dict[str, int] = {}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FILTER (WHERE dq_reason IS NULL), count(*) "
            "FROM ods.v_raw_typed WHERE batch_id = %(batch_id)s",
            params,
        )
        good_rows, total_rows = cur.fetchone()
        for name, sql in load_steps(sql_path):
            cur.execute(sql, params)
            rowcounts[name] = cur.rowcount
            log.info("  шаг %-18s строк: %d", name, cur.rowcount)

    inserted = rowcounts["insert_new"]
    updated = rowcounts["update_changed"]
    return {
        "ods_inserted": inserted,
        "ods_updated": updated,
        "ods_deleted": rowcounts["soft_delete"],
        "ods_quarantined": rowcounts["quarantine_insert"],
        "ods_unchanged": good_rows - inserted - updated,
        "batch_rows": total_rows,
    }
