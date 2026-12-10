"""Пакеты: идентификатор, время среза, журнал meta.batch_log (= хранение прогресса)."""
from __future__ import annotations

import logging
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from . import settings
from .landing import file_sha256

log = logging.getLogger(__name__)
DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")


@dataclass
class Batch:
    batch_id: str          # 'demo-2026-12-01' | 'api-2026-12-09'
    batch_ts: str          # ISO-время среза, граница истории SCD2
    source: str            # 'file' | 'api'
    source_ref: str        # путь к файлу или URL
    landing_path: str      # абсолютный путь к зафиксированному входу
    file_sha256: str | None = None
    api_count: int | None = None
    slice: str | None = None

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "Batch":
        return cls(**data)


def day_start_utc(moment: datetime) -> datetime:
    moment = moment.astimezone(timezone.utc)
    return datetime(moment.year, moment.month, moment.day, tzinfo=timezone.utc)


def file_batch(batch_file: str, logical_date: datetime) -> Batch:
    """Пакет из файла: batch_id = имя файла, время среза = дата из имени (иначе дата запуска)."""
    path = Path(batch_file)
    if not path.is_absolute():
        path = settings.PROJECT_DIR / path
    if not path.exists():
        raise FileNotFoundError(f"Файл пакета не найден: {path}")
    name = path.name
    batch_id = name[: -len(".jsonl.gz")] if name.endswith(".jsonl.gz") else path.stem
    match = DATE_RE.search(name)
    ts = (datetime.fromisoformat(match.group(1)).replace(tzinfo=timezone.utc)
          if match else day_start_utc(logical_date))
    return Batch(
        batch_id=batch_id, batch_ts=ts.isoformat(), source="file",
        source_ref=str(path.relative_to(settings.PROJECT_DIR)) if path.is_relative_to(settings.PROJECT_DIR) else str(path),
        landing_path=str(path), file_sha256=file_sha256(path), slice=settings.slice_label(),
    )


def api_batch(logical_date: datetime) -> Batch:
    """Пакет из API: один пакет на дату запуска (logical date). Файл landing создаёт extract."""
    ts = day_start_utc(logical_date)
    batch_id = f"api-{ts.date().isoformat()}"
    return Batch(
        batch_id=batch_id, batch_ts=ts.isoformat(), source="api",
        source_ref=f"{settings.GBIF_API_URL}/occurrence/search?{settings.slice_label()}",
        landing_path=str(settings.LANDING_DIR / f"{batch_id}.jsonl.gz"), slice=settings.slice_label(),
    )


# ---------------------------------------------------------------------------
# meta.batch_log
# ---------------------------------------------------------------------------
REGISTER_SQL = """
INSERT INTO meta.batch_log (
    batch_id, batch_ts, source, source_ref, landing_path, file_sha256, slice, api_count,
    status, runs, last_run_id, started_at
) VALUES (
    %(batch_id)s, %(batch_ts)s::timestamptz, %(source)s, %(source_ref)s, %(landing_path)s,
    %(file_sha256)s, %(slice)s, %(api_count)s, 'extracted', 1, %(run_id)s, now()
)
ON CONFLICT (batch_id) DO UPDATE SET
    runs         = meta.batch_log.runs + 1,
    status       = 'extracted',
    source_ref   = EXCLUDED.source_ref,
    landing_path = EXCLUDED.landing_path,
    file_sha256  = EXCLUDED.file_sha256,
    api_count    = COALESCE(EXCLUDED.api_count, meta.batch_log.api_count),
    last_run_id  = EXCLUDED.last_run_id,
    started_at   = now(),
    finished_at  = NULL
RETURNING runs
"""

UPDATABLE = {
    "status", "raw_rows", "raw_duplicates", "ods_inserted", "ods_updated", "ods_deleted",
    "ods_unchanged", "ods_quarantined", "ods_applied", "finished_at",
}


def register(conn, batch: Batch, run_id: str) -> int:
    """Регистрирует пакет (или повтор). Возвращает номер запуска этого пакета."""
    with conn.cursor() as cur:
        cur.execute("SELECT file_sha256 FROM meta.batch_log WHERE batch_id = %s", (batch.batch_id,))
        prev = cur.fetchone()
        if prev and prev[0] and batch.file_sha256 and prev[0] != batch.file_sha256:
            log.warning("Пакет %s уже был, но вход изменился (sha256 %s -> %s)",
                        batch.batch_id, prev[0][:12], batch.file_sha256[:12])
        cur.execute(REGISTER_SQL, {**batch.to_dict(), "run_id": run_id})
        return cur.fetchone()[0]


def update(conn, batch_id: str, **fields) -> None:
    unknown = set(fields) - UPDATABLE
    if unknown:
        raise ValueError(f"Неизвестные поля batch_log: {unknown}")
    sets = ", ".join(f"{k} = %({k})s" for k in fields)
    with conn.cursor() as cur:
        cur.execute(f"UPDATE meta.batch_log SET {sets} WHERE batch_id = %(batch_id)s",
                    {**fields, "batch_id": batch_id})


def finish(conn, batch_id: str, status: str) -> None:
    with conn.cursor() as cur:
        cur.execute("UPDATE meta.batch_log SET status = %s, finished_at = now() WHERE batch_id = %s",
                    (status, batch_id))


def log_run(conn, run_id: str, batch_id: str, merge_status: str, stats: dict) -> None:
    """Строка в meta.batch_runs: результат именно этого запуска (повтор не затирает первый)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO meta.batch_runs (run_id, batch_id, merge_status, raw_rows, ods_inserted, ods_updated,
                                         ods_deleted, ods_unchanged, ods_quarantined, ods_total_rows, ods_active_rows)
            SELECT %(run_id)s, %(batch_id)s, %(merge_status)s,
                   (SELECT count(*) FROM raw.gbif_occurrence WHERE batch_id = %(batch_id)s),
                   %(ods_inserted)s, %(ods_updated)s, %(ods_deleted)s, %(ods_unchanged)s, %(ods_quarantined)s,
                   count(*), count(*) FILTER (WHERE NOT is_deleted)
            FROM ods.occurrence
            ON CONFLICT (run_id) DO UPDATE SET
                merge_status = EXCLUDED.merge_status, raw_rows = EXCLUDED.raw_rows,
                ods_inserted = EXCLUDED.ods_inserted, ods_updated = EXCLUDED.ods_updated,
                ods_deleted = EXCLUDED.ods_deleted, ods_unchanged = EXCLUDED.ods_unchanged,
                ods_quarantined = EXCLUDED.ods_quarantined, ods_total_rows = EXCLUDED.ods_total_rows,
                ods_active_rows = EXCLUDED.ods_active_rows, logged_at = now()
            """,
            {"run_id": run_id, "batch_id": batch_id, "merge_status": merge_status,
             **{k: stats.get(k) for k in ("ods_inserted", "ods_updated", "ods_deleted",
                                          "ods_unchanged", "ods_quarantined")}},
        )


def latest_applied(conn, exclude_batch_id: str) -> dict | None:
    """Последний применённый к ODS пакет (водяной знак инкремента)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT batch_id, batch_ts, raw_rows FROM meta.batch_log
            WHERE ods_applied AND batch_id <> %s
            ORDER BY batch_ts DESC, finished_at DESC NULLS LAST
            LIMIT 1
            """,
            (exclude_batch_id,),
        )
        row = cur.fetchone()
    return None if row is None else {"batch_id": row[0], "batch_ts": row[1], "raw_rows": row[2]}
