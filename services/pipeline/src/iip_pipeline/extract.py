"""Full-snapshot extract of MongoDB collections into the raw Parquet layer.

Each file is written next to its destination, under a temporary name of its own
(`<name>.<random>.tmp`), and moved over it with `os.replace` only after the writer closed
cleanly, so a failed run leaves the previous file untouched and two overlapping writers never
share a temporary file. The manifest is written last, the same way, and names the run that
produced the files.
"""

import json
import logging
import os
import uuid
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq
from pymongo.database import Database

from iip_pipeline.raw import EVENTS_SCHEMA, READINGS_SCHEMA, Row, event_row, reading_row
from iip_pipeline.settings import make_mongo, settings_from_env

Document = Mapping[str, Any]

log = logging.getLogger("iip_pipeline")

BATCH_SIZE: Final = 10_000
READINGS: Final = "sensor_readings"
EVENTS: Final = "machine_events"
MANIFEST: Final = "_manifest.json"


def _tmp(dest: Path) -> Path:
    return dest.with_name(f"{dest.name}.{uuid.uuid4().hex}.tmp")


def write_parquet(
    docs: Iterable[Document],
    dest: Path,
    convert: Callable[[Document], Row],
    schema: pa.Schema,
    batch_size: int = BATCH_SIZE,
) -> int:
    """Write every converted document to `dest`, replacing it only on success; the row count."""
    tmp = _tmp(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    rows = 0
    try:
        with pq.ParquetWriter(tmp, schema) as writer:
            batch: list[Row] = []
            for doc in docs:
                batch.append(convert(doc))
                if len(batch) >= batch_size:
                    writer.write_table(pa.Table.from_pylist(batch, schema=schema))
                    rows += len(batch)
                    batch = []
            if batch:
                writer.write_table(pa.Table.from_pylist(batch, schema=schema))
                rows += len(batch)
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)
    return rows


def extract(
    db: Database[dict[str, Any]], name: str, raw_dir: Path, batch_size: int = BATCH_SIZE
) -> int:
    """Snapshot collection `name` (`sensor_readings` or `machine_events`) into `raw_dir`."""
    converters: dict[str, tuple[Callable[[Document], Row], pa.Schema]] = {
        READINGS: (reading_row, READINGS_SCHEMA),
        EVENTS: (event_row, EVENTS_SCHEMA),
    }
    convert, schema = converters[name]
    cursor = db[name].find({}, batch_size=batch_size)
    try:
        return write_parquet(cursor, raw_dir / f"{name}.parquet", convert, schema, batch_size)
    finally:
        cursor.close()


def extract_from_env(name: str, env: Mapping[str, str]) -> int:
    """One Airflow extract task: settings from `env`, then `extract`; the row count."""
    settings = settings_from_env(env)
    client = make_mongo(settings)
    try:
        rows = extract(client[settings.mongo_database], name, settings.raw_dir)
    finally:
        client.close()
    log.info("extracted %s: rows=%d dest=%s", name, rows, settings.raw_dir.as_posix())
    return rows


def manifest_from_env(counts: Mapping[str, int], env: Mapping[str, str], now: datetime) -> Path:
    """The Airflow manifest task: runs only after both extract tasks succeeded."""
    settings = settings_from_env(env)
    return write_manifest(settings.raw_dir, settings.mongo_database, counts, now)


def manifest(database: str, counts: Mapping[str, int], now: datetime) -> dict[str, object]:
    return {
        "extracted_at": now.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "database": database,
        "tables": dict(counts),
    }


def write_manifest(raw_dir: Path, database: str, counts: Mapping[str, int], now: datetime) -> Path:
    """Atomically write `_manifest.json`; run it only after every extract succeeded."""
    dest = raw_dir / MANIFEST
    tmp = _tmp(dest)
    raw_dir.mkdir(parents=True, exist_ok=True)
    try:
        tmp.write_text(json.dumps(manifest(database, counts, now), indent=2) + "\n", "utf-8")
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)
    return dest
