"""`iip-load-events`: load the documented failure intervals into MongoDB `machine_events`.

Reads `data/reference/failure_intervals.csv` (run from the repository root) and upserts one
failure record per row, by a deterministic `_id`, so re-running it is safe. It never deletes:
failure records that are no longer in the file are reported as stale. Run with
`uv run --env-file .env iip-load-events`. Exit 0 when every record is stored and none is stale,
1 on an error, 3 when stale records need a human.
"""

import argparse
import logging
import os
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from iip_core.events import DEFAULT_MACHINE_ID
from iip_core.logs import log_handler
from iip_core.machine_events import FAILURE, failure_event
from iip_dataset.errors import SchemaError
from iip_dataset.reference import load_failure_intervals
from pymongo.collection import Collection
from pymongo.errors import PyMongoError, WriteError

from iip_processor import mongo_store as ms
from iip_processor.loop import FatalError, TransientError

COLLECTION: Final = "machine_events"
DEFAULT_FILE: Final = Path("data/reference/failure_intervals.csv")
EXIT_STALE: Final = 3

Document = dict[str, Any]

log = logging.getLogger("iip_load_events")


def read_records(path: Path, machine_id: str = DEFAULT_MACHINE_ID) -> list[Document]:
    """The failure documents for every row of the file. Raises `SchemaError` or `ValueError`."""
    frame = load_failure_intervals(path)
    records = [
        failure_event(
            row=int(r["row"]),
            source_nr=str(r["source_nr"]),
            start=r["start"].to_pydatetime(),
            end=r["end"].to_pydatetime(),
            failure=str(r["failure"]),
            severity=str(r["severity"]),
            report=str(r["report"]),
            machine_id=machine_id,
            source_file=path.name,
        )
        for r in frame.to_dict("records")
    ]
    # Two rows with one row number share an `_id`; storing both would silently keep only one.
    counts = Counter(int(row) for row in frame["row"])
    repeated = sorted(row for row, count in counts.items() if count > 1)
    if repeated:
        rows = ", ".join(map(str, repeated))
        raise ValueError(f"{path.name}: repeated row numbers: {rows}")
    return records


@dataclass(frozen=True)
class LoadResult:
    inserted: int
    updated: int
    unchanged: int
    stale: tuple[str, ...]


def load(events: Collection[Document], records: Sequence[Document]) -> LoadResult:
    """Upsert each record by `_id`, writing only those that differ from what is stored."""
    inserted = updated = unchanged = 0
    stored = {doc["_id"]: doc for doc in events.find({"_id": {"$in": [r["_id"] for r in records]}})}
    for record in records:
        current = stored.get(record["_id"])
        if current == record:
            unchanged += 1
            continue
        events.replace_one({"_id": record["_id"]}, record, upsert=True)
        if current is None:
            inserted += 1
        else:
            updated += 1
    known = {r["_id"] for r in records}
    stale = tuple(
        sorted(
            str(doc["_id"])
            for doc in events.find({"event_type": FAILURE}, {"_id": 1})
            if doc["_id"] not in known
        )
    )
    return LoadResult(inserted, updated, unchanged, stale)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="iip-load-events",
        description=(
            "Load the documented failure intervals into MongoDB machine_events (idempotent; "
            "never deletes). Exit 0: stored, 1: error, 3: failure records no longer in the file. "
            "Credentials come from MONGO_ROOT_USERNAME / MONGO_ROOT_PASSWORD; run from the "
            "repository root with `uv run --env-file .env`."
        ),
    )
    parser.add_argument(
        "--file",
        type=Path,
        default=DEFAULT_FILE,
        help=f"failure interval CSV (default: {DEFAULT_FILE.as_posix()})",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    env = os.environ if env is None else env
    try:
        logging.basicConfig(level=logging.INFO, handlers=[log_handler(env, "iip-load-events")])
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    args = parse_args(argv)
    try:
        settings = ms.settings_from_env(env)
        records = read_records(args.file)
    except (SchemaError, ValueError) as exc:
        log.error("%s", exc)
        return 1

    client = ms.make_client(settings)
    try:
        ms.check_mongo(client, settings)
        result = load(client[settings.database][COLLECTION], records)
    except ms.StartupError as exc:
        log.error("%s", exc)
        return 1
    except WriteError as exc:
        log.error("%s rejected a record (code %s): %s", COLLECTION, exc.code, exc.details)
        return 1
    except PyMongoError as exc:
        error: FatalError | TransientError = ms.classify(exc, f"{COLLECTION} load")
        log.error("%s", error)
        return 1
    finally:
        client.close()

    log.info(
        "summary: database=%s file=%s records=%d inserted=%d updated=%d unchanged=%d stale=%d",
        settings.database,
        args.file.as_posix(),
        len(records),
        result.inserted,
        result.updated,
        result.unchanged,
        len(result.stale),
    )
    for event_id in result.stale:
        log.warning("stale: %s (not in the file; not deleted)", event_id)
    return EXIT_STALE if result.stale else 0
