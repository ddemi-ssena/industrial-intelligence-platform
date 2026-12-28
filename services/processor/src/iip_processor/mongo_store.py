"""MongoDB adapters: the ADR-0002 ledger and `sensor_readings` writes, insert-if-absent writes
into `data_quality_logs`, and the startup check."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, Protocol

from pymongo import MongoClient, UpdateOne
from pymongo.collection import Collection as PyCollection
from pymongo.errors import BulkWriteError, ConnectionFailure, OperationFailure, PyMongoError
from pymongo.write_concern import WriteConcern

from iip_processor.loop import DqWrite, FatalError, TransientError
from iip_processor.persistence import CLAIMED, DONE, PERSISTED, Claim

COLLECTION: Final = "data_quality_logs"
LEDGER: Final = "ingest_ledger"
READINGS: Final = "sensor_readings"
LEASE_MS: Final = 60_000
DEFAULT_HOST: Final = "localhost"  # containers set MONGO_HOST=mongo (docker-compose.yml)
DEFAULT_PORT: Final = 27017
DEFAULT_DATABASE: Final = "iip"
SERVER_SELECTION_TIMEOUT_MS: Final = 5_000
CLIENT_TIMEOUT_MS: Final = 10_000  # every operation; a timed-out write has an unknown outcome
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
    host: str = DEFAULT_HOST

    def __repr__(self) -> str:  # never show the password, even in a traceback
        return (
            f"MongoSettings(username={self.username!r}, host={self.host!r}, port={self.port}, "
            f"db={self.database!r})"
        )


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
        env.get("MONGO_HOST") or DEFAULT_HOST,
    )


def make_client(
    settings: MongoSettings, appname: str = "iip-processor"
) -> MongoClient[dict[str, Any]]:
    return MongoClient(
        settings.host,
        settings.port,
        username=settings.username,
        password=settings.password,
        authSource="admin",
        tz_aware=True,
        serverSelectionTimeoutMS=SERVER_SELECTION_TIMEOUT_MS,
        timeoutMS=CLIENT_TIMEOUT_MS,
        appname=appname,
    )


def check_mongo(client: MongoClient[dict[str, Any]], settings: MongoSettings) -> None:
    try:
        client.admin.command("ping")
    except ConnectionFailure as exc:
        raise StartupError(
            f"cannot reach MongoDB at {settings.host}:{settings.port} ({type(exc).__name__}); "
            f"{START_HINT}"
        ) from exc
    except OperationFailure as exc:
        raise StartupError(
            f"MongoDB rejected user {settings.username!r} (code {exc.code}); check "
            "MONGO_ROOT_USERNAME and MONGO_ROOT_PASSWORD in .env"
        ) from exc


def describe(exc: PyMongoError) -> str:
    """The error without the document: pymongo's text for a server error also holds the refused
    documents (`op`) and the values a validator checked (`errInfo`), which must not be logged."""
    if isinstance(exc, BulkWriteError):
        writes = exc.details.get("writeErrors", [])
        # A duplicate key is usually harmless, so it must not hide the error that matters.
        relevant = [e for e in writes if e.get("code") != DUPLICATE_KEY]
        errors = [*relevant, *exc.details.get("writeConcernErrors", []), *writes]
        if not errors:
            return "no error details"
        return f"code {errors[0].get('code')}: {errors[0].get('errmsg')}"
    if isinstance(exc, OperationFailure) and exc.details is not None:
        return f"code {exc.code}: {exc.details.get('errmsg')}"
    return str(exc)


def classify(exc: PyMongoError, what: str) -> TransientError | FatalError:
    """Connection problems and timeouts are retryable (a timed-out write may still have been
    applied, ADR-0002); anything else stops the processor."""
    if isinstance(exc, ConnectionFailure) or exc.timeout:
        return TransientError(f"{what}: MongoDB unavailable or timed out ({type(exc).__name__})")
    return FatalError(f"{what} failed ({type(exc).__name__}: {describe(exc)})")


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
            raise FatalError(f"data_quality_logs write failed: {describe(exc)}") from exc
        except PyMongoError as exc:
            raise classify(exc, "data_quality_logs write") from exc


Document = dict[str, Any]


class MongoReadings:
    """The `ReadingBackend` over `ingest_ledger` and `sensor_readings` (ADR-0002).

    Leases use the server clock (`$$NOW`), so processor clocks never matter. Every mark is
    fenced on `{owner, token}`; the time series insert cannot be, which is why its payload is
    deterministic and readers collapse copies on `event_id`.
    """

    def __init__(self, ledger: PyCollection[Document], readings: PyCollection[Document]) -> None:
        self._ledger = ledger
        self._readings = readings.with_options(write_concern=WriteConcern(j=True))

    def claim(self, ids: Sequence[str], owner: str) -> dict[str, Claim]:
        # MongoDB rejects `$expr` in an upsert's filter (code 224), so the filter excludes only
        # DONE and the lease rule is evaluated inside the pipeline: an entry that is new, past
        # its lease, or already this owner's is taken; any other entry is rewritten unchanged.
        mine = {"$literal": owner}
        take = {
            "$or": [
                {"$eq": [{"$type": "$token"}, "missing"]},
                {"$lt": ["$lease_until", "$$NOW"]},
                {"$eq": ["$owner", mine]},
            ]
        }
        update = [
            {
                "$set": {
                    "state": {"$cond": [take, CLAIMED, "$state"]},
                    "owner": {"$cond": [take, mine, "$owner"]},
                    "token": {"$cond": [take, {"$add": [{"$ifNull": ["$token", 0]}, 1]}, "$token"]},
                    "lease_until": {"$cond": [take, {"$add": ["$$NOW", LEASE_MS]}, "$lease_until"]},
                    "persisted_token": {"$ifNull": ["$persisted_token", None]},
                }
            }
        ]
        requests = [UpdateOne({"_id": i, "state": {"$ne": DONE}}, update, upsert=True) for i in ids]
        try:
            result = self._ledger.bulk_write(requests, ordered=False)
            fresh = set((result.upserted_ids or {}).values())
        except BulkWriteError as exc:
            # A duplicate key means the entry exists but is not claimable: leased or DONE.
            others = [
                e for e in exc.details.get("writeErrors", []) if e.get("code") != DUPLICATE_KEY
            ]
            if others or exc.details.get("writeConcernErrors"):
                raise classify(exc, f"{LEDGER} claim") from exc
            fresh = {u["_id"] for u in exc.details.get("upserted", [])}
        except PyMongoError as exc:
            raise classify(exc, f"{LEDGER} claim") from exc
        entries = self._find(ids, f"{LEDGER} read after claim")
        return {
            e["_id"]: Claim(e["state"], e["owner"], int(e["token"]), e["_id"] in fresh)
            for e in entries
        }

    def existing(self, ids: Sequence[str]) -> set[str]:
        try:
            return {str(i) for i in self._readings.distinct("event_id", {"event_id": {"$in": ids}})}
        except PyMongoError as exc:
            raise classify(exc, f"{READINGS} copy check") from exc

    def insert(self, documents: Sequence[dict[str, object]]) -> None:
        try:
            self._readings.insert_many(list(documents), ordered=False)
        except PyMongoError as exc:
            raise classify(exc, f"{READINGS} insert") from exc

    def mark_persisted(self, claims: Mapping[str, Claim]) -> set[str]:
        return self._mark(claims, PERSISTED, persisted=True)

    def mark_done(self, claims: Mapping[str, Claim]) -> set[str]:
        return self._mark(claims, DONE, persisted=False)

    def release(self, claims: Mapping[str, Claim]) -> None:
        requests = [
            UpdateOne(
                {"_id": i, "owner": c.owner, "token": c.token},
                [{"$set": {"lease_until": {"$subtract": ["$$NOW", 1]}}}],  # past: claimable now
            )
            for i, c in claims.items()
        ]
        try:
            self._ledger.bulk_write(requests, ordered=False)
        except PyMongoError as exc:
            raise classify(exc, f"{LEDGER} release") from exc

    def _mark(self, claims: Mapping[str, Claim], state: str, *, persisted: bool) -> set[str]:
        what = f"{LEDGER} mark {state}"
        requests = [
            UpdateOne(
                {"_id": i, "owner": c.owner, "token": c.token},
                {
                    "$set": {"state": state, "persisted_token": c.token}
                    if persisted
                    else {"state": state}
                },
            )
            for i, c in claims.items()
        ]
        try:
            self._ledger.bulk_write(requests, ordered=False)
        except PyMongoError as exc:
            raise classify(exc, what) from exc
        return {
            e["_id"]
            for e in self._find(list(claims), what)
            if e["state"] == state
            and (e["owner"], int(e["token"])) == (claims[e["_id"]].owner, claims[e["_id"]].token)
        }

    def _find(self, ids: Sequence[str], what: str) -> list[Document]:
        try:
            return list(
                self._ledger.find({"_id": {"$in": list(ids)}}, {"state": 1, "owner": 1, "token": 1})
            )
        except PyMongoError as exc:
            raise classify(exc, what) from exc
