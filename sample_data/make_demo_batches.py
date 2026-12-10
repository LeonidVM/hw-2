"""Создаёт демо-пакеты в sample_data/ из одной реальной страницы GBIF.

Запуск (один раз, внутри контейнера Airflow):
    docker compose exec airflow-scheduler python /opt/airflow/sample_data/make_demo_batches.py

Файлы уже созданы и лежат в репозитории — повторно запускать не нужно.
Чтобы перезаписать: добавьте --force.
"""
import logging
import sys
from pathlib import Path

sys.path.insert(0, "/opt/airflow/src")

from gbif_etl.demo import build_batches, fetch_seed, write_batches  # noqa: E402
from gbif_etl.extract import GbifClient  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
OUT_DIR = Path(__file__).resolve().parent


def main() -> None:
    if (OUT_DIR / "demo-2026-12-01.jsonl.gz").exists() and "--force" not in sys.argv:
        print("Демо-пакеты уже есть в sample_data/ — вход зафиксирован. Для перезаписи: --force")
        return
    seed = fetch_seed(GbifClient())
    batches, manifest = build_batches(seed)
    hashes = write_batches(OUT_DIR, batches, manifest)
    print(f"Seed: {len(seed)} реальных записей GBIF")
    for name, records in batches.items():
        print(f"  {name}.jsonl.gz  записей: {len(records):4d}  sha256: {hashes[name][:16]}…")
    print("Ожидаемый результат demo-2026-12-08:", manifest["expected_ods_after_demo_02"])
    print(f"Подробности: {OUT_DIR / 'demo_manifest.json'}")


if __name__ == "__main__":
    main()
