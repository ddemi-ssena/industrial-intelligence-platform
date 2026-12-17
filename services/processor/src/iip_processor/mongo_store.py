"""MongoDB adapter: insert-if-absent writes into `data_quality_logs`, plus the startup check."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, Protocol

from pymongo import MongoClient, UpdateOne
from pymongo.errors import BulkWriteError, ConnectionFailure, OperationFailure, PyMongoError

from iip_processor.loop import DqWrite, FatalError, TransientError

COLLECTION: Final = "data_quality_logs"
DEFAULT_PORT: Final = 27017
DEFAULT_DATABASE: Final = "iip"
SERVER_SELECTION_TIMEOUT_MS: Final = 5_000
DUPLICATE_KEY: Final = 11000
START_HINT: Final = "start it with `docker compose --profile core up -d`"


class StartupError(Exception):
    """MongoDB is unreachable or rejects the credentials; the message says how to fix it."""


@dataclass(frozen=True)
class MongoSettings:
    username: str
    password: str
    port: int
    database: str

    def __repr__(self) -> str:  # never show the password, even in a traceback
        return f"MongoSettings(username={self.username!r}, port={self.port}, db={self.database!r})"


def settings_from_env(env: Mapping[str, str]) -> MongoSettings:
    """Read the `.env` variables; raises `ValueError` naming what is missing or invalid."""
    missing = [n for n in ("MONGO_ROOT_USERNAME", "MONGO_ROOT_PASSWORD") if not env.get(n)]
    if missing:
        raise ValueError(
            f"{' and '.join(missing)} not set; copy .env.example to .env and run "
            "`uv run --env-file .env iip-processor`"
        )
    port_text = env.get("MONGO_PORT") or str(DEFAULT_PORT)
    if not port_text.isdigit() or not 0 < int(port_text) < 65536:
        raise ValueError(f"MONGO_PORT must be a port number, got {port_text!r}")
    return MongoSettings(
        env["MONGO_ROOT_USERNAME"],
        env["MONGO_ROOT_PASSWORD"],
        int(port_text),
        env.get("MONGO_DATABASE") or DEFAULT_DATABASE,
    )


def make_client(settings: MongoSettings) -> MongoClient[dict[str, Any]]:
    return MongoClient(
        "localhost",
        settings.port,
        username=settings.username,
        password=settings.password,
        authSource="admin",
        tz_aware=True,
        serverSelectionTimeoutMS=SERVER_SELECTION_TIMEOUT_MS,
        appname="iip-processor",
    )


def check_mongo(client: MongoClient[dict[str, Any]], settings: MongoSettings) -> None:
    try:
        client.admin.command("ping")
    except ConnectionFailure as exc:
        raise StartupError(
            f"cannot reach MongoDB at localhost:{settings.port} ({type(exc).__name__}); "
            f"{START_HINT}"
        ) from exc
    except OperationFailure as exc:
        raise StartupError(
            f"MongoDB rejected user {settings.username!r} (code {exc.code}); check "
            "MONGO_ROOT_USERNAME and MONGO_ROOT_PASSWORD in .env"
        ) from exc


class Collection(Protocol):
    def bulk_write(self, requests: list[UpdateOne], *, ordered: bool) -> Any: ...


def document(write: DqWrite, logged_at: datetime) -> dict[str, object]:
    """The `data_quality_logs` fields set on insert (`_id` comes from the filter)."""
    entry = write.entry
    doc: dict[str, object] = {
        "stage": entry.stage,
        "reason": entry.reason,
        "issues": [{"field": i.field, "code": i.code} for i in entry.issues],
        "event_id": entry.event_id,
        "machine_id": entry.machine_id,
        "timestamp": entry.timestamp,
        "dlq": {"partition": write.partition, "offset": write.offset},
    }
    if entry.record is not None:
        doc["record"] = entry.record
    else:
        doc["record_text"] = entry.record_text
    doc["logged_at"] = logged_at
    return doc


class MongoStore:
    """Upserts with `$setOnInsert`, so a repeated entry neither duplicates nor changes a document.
    Connection problems are retryable; anything else stops the processor."""

    def __init__(
        self, collection: Collection, now: Callable[[], datetime] = lambda: datetime.now(UTC)
    ) -> None:
        self._collection = collection
        self._now = now

    def write(self, writes: Sequence[DqWrite]) -> None:
        logged_at = self._now()
        requests = [
            UpdateOne({"_id": w.entry.id}, {"$setOnInsert": document(w, logged_at)}, upsert=True)
            for w in writes
        ]
        try:
            self._collection.bulk_write(requests, ordered=False)
        except BulkWriteError as exc:
            errors = exc.details.get("writeErrors", [])
            # Two upserts of the same new _id can race; the loser's duplicate key is harmless.
            duplicates_only = errors and all(e.get("code") == DUPLICATE_KEY for e in errors)
            if duplicates_only and not exc.details.get("writeConcernErrors"):
                return
            raise FatalError(f"data_quality_logs write failed: {errors[:1]}") from exc
        except ConnectionFailure as exc:
            raise TransientError(f"MongoDB unavailable ({type(exc).__name__})") from exc
        except PyMongoError as exc:
            raise FatalError(
                f"data_quality_logs write failed ({type(exc).__name__}: {exc})"
            ) from exc
