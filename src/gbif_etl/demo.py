"""Генератор демонстрационных пакетов из ОДНОЙ реальной страницы GBIF.

Зачем: GBIF — живой источник, за несколько дней в нём почти ничего не меняется,
а показать надо новые / изменённые / удалённые / плохие записи и повтор.
Поэтому берём 300 реальных записей (seed) и детерминированно строим из них
три зафиксированных пакета (все правки перечислены в manifest):

  demo-2026-12-01         «начальное состояние»: seed без 15 самых новых записей,
                          у 4 записей «старые» значения (до переопределения вида / до уточнения региона)
  demo-2026-12-08         «через неделю»: все 300 записей с актуальными значениями, кроме
                          3 «удалённых в источнике»; 2 записи испорчены -> карантин
  demo-2026-12-15-broken  «сломанная выгрузка»: только первые 20 записей -> проверка качества
                          snapshot_not_shrunk должна уронить задачу
"""
from __future__ import annotations

import copy
import json
import logging
from pathlib import Path

from . import settings
from .extract import GbifClient, slim_record
from .landing import write_jsonl_gz

log = logging.getLogger(__name__)

SEED_SIZE = 300
LATE_ARRIVALS = 15      # самые новые ключи: в пакете 1 их ещё нет
RENAMED_SPECIES = "Felis silvestris"


def fetch_seed(client: GbifClient, size: int = SEED_SIZE) -> list[dict]:
    page = client.search_page(settings.slice_params(), 0, size)
    records = [slim_record(r) for r in page.get("results") or [] if r.get("key") is not None]
    unique = {int(r["key"]): r for r in records}
    return [unique[k] for k in sorted(unique)]


def build_batches(seed: list[dict]) -> tuple[dict[str, list[dict]], dict]:
    """Возвращает {имя_пакета: записи} и manifest с перечнем изменений."""
    if len(seed) < 60:
        raise ValueError(f"Слишком мало записей для демо: {len(seed)}")
    seed = sorted(seed, key=lambda r: int(r["key"]))
    keys = [int(r["key"]) for r in seed]
    late = keys[-LATE_ARRIVALS:]
    pool = [r for r in seed if int(r["key"]) not in late]   # кандидаты для правок

    used: set[int] = set()

    def take(predicate, n: int, fallback=None) -> list[int]:
        picked = [int(r["key"]) for r in pool if int(r["key"]) not in used and predicate(r)][:n]
        if len(picked) < n and fallback is not None:  # запасной вариант, если подходящих мало
            picked += [int(r["key"]) for r in pool
                       if int(r["key"]) not in used and int(r["key"]) not in picked and fallback(r)][: n - len(picked)]
        used.update(picked)
        return picked

    reidentified = take(lambda r: r.get("species") == "Felis catus", 2,
                        fallback=lambda r: r.get("species") not in (None, RENAMED_SPECIES))
    region_fixed = take(lambda r: bool(r.get("stateProvince")), 2)
    deleted = take(lambda r: True, 3)
    bad_coords = take(lambda r: True, 1)
    bad_name = take(lambda r: bool(r.get("scientificName")), 1)

    by_key = {int(r["key"]): r for r in seed}

    # --- Пакет 1: «неделю назад» ---
    batch1 = []
    for key in keys:
        if key in late:
            continue
        rec = copy.deepcopy(by_key[key])
        if key in reidentified:      # раньше особь была определена как лесной кот
            rec["species"] = RENAMED_SPECIES
            rec["scientificName"] = "Felis silvestris Schreber, 1777"
        if key in region_fixed:      # раньше регион не был указан
            rec.pop("stateProvince", None)
        batch1.append(rec)

    # --- Пакет 2: «сейчас» ---
    batch2 = []
    for key in keys:
        if key in deleted:
            continue
        rec = copy.deepcopy(by_key[key])
        if key in bad_coords:
            rec["decimalLatitude"] = 123.4          # недопустимая широта -> карантин
        if key in bad_name:
            rec.pop("scientificName", None)         # нет научного названия -> карантин
            rec.pop("species", None)
        batch2.append(rec)

    # --- Пакет 3: «сломанная выгрузка» ---
    batch3 = copy.deepcopy(batch2[:20])

    batches = {
        "demo-2026-12-01": batch1,
        "demo-2026-12-08": batch2,
        "demo-2026-12-15-broken": batch3,
    }
    good2 = len(batch2) - 2
    manifest = {
        "seed": {"source": f"{settings.GBIF_API_URL}/occurrence/search?{settings.slice_label()}&limit={len(seed)}",
                 "records": len(seed), "key_min": keys[0], "key_max": keys[-1]},
        "batches": {name: len(recs) for name, recs in batches.items()},
        "changes_demo_01_to_02": {
            "new_late_arrivals": late,
            "changed_species_reidentified": reidentified,
            "changed_state_province_filled": region_fixed,
            "deleted_in_source": deleted,
            "quarantine_bad_latitude": bad_coords,
            "quarantine_missing_scientific_name": bad_name,
        },
        "expected_ods_after_demo_02": {
            "inserted": len(late),
            "updated": len(reidentified) + len(region_fixed),
            "deleted": len(deleted),
            "quarantined": 2,
            "unchanged": good2 - len(late) - len(reidentified) - len(region_fixed),
            "ods_rows_total": len(batch1) + len(late),
            "ods_rows_active": len(batch1) + len(late) - len(deleted),
        },
        "expected_on_repeat_of_demo_02": {"inserted": 0, "updated": 0, "deleted": 0},
        "expected_demo_15_broken": "dq_batch -> FAILED (snapshot_not_shrunk), ODS не меняется",
    }
    return batches, manifest


def write_batches(out_dir: Path, batches: dict[str, list[dict]], manifest: dict) -> dict[str, str]:
    out_dir.mkdir(parents=True, exist_ok=True)
    hashes = {}
    for name, records in batches.items():
        hashes[name] = write_jsonl_gz(records, out_dir / f"{name}.jsonl.gz")
    manifest = {**manifest, "sha256": hashes}
    (out_dir / "demo_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
                                                encoding="utf-8")
    return hashes
