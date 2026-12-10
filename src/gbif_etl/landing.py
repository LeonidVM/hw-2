"""Landing-зона: пакет фиксируется в файл jsonl.gz, повторный запуск читает тот же файл."""
from __future__ import annotations

import gzip
import hashlib
import json
import os
from pathlib import Path


def write_jsonl_gz(records: list[dict], path: Path) -> str:
    """Пишет атомарно (через .tmp) и детерминированно (mtime=0), возвращает sha256 файла."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as raw_file:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_file, mtime=0) as gz:
            for rec in records:
                gz.write((json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8"))
    os.replace(tmp, path)
    return file_sha256(path)


def read_jsonl_gz(path: Path) -> list[dict]:
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()
