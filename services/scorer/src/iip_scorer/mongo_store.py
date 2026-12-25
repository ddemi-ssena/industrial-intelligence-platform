"""The scorer's MongoDB adapter: insert-if-absent anomaly records into `machine_events`."""

from collections.abc import Sequence
from typing import Any, Final, Protocol

from iip_processor.loop import FatalError
from iip_processor.mongo_store import DUPLICATE_KEY, classify
from pymongo.errors import BulkWriteError, PyMongoError

COLLECTION: Final = "machine_events"
APP_NAME: Final = "iip-scorer"


class Collection(Protocol):
    def insert_many(self, documents: Sequence[dict[str, object]], *, ordered: bool) -> Any: ...


class MongoAnomalies:
    """`insert_many(ordered=False)`: a duplicate `_id` means the anomaly is already stored and
    counts as success; connection problems are retryable; anything else stops the scorer."""

    def __init__(self, collection: Collection) -> None:
        self._collection = collection

    def insert(self, documents: Sequence[dict[str, object]]) -> int:
        if not documents:
            return 0
        try:
            # insert_many adds nothing to the dicts: each already has its `_id`.
            self._collection.insert_many(list(documents), ordered=False)
        except BulkWriteError as exc:
            errors = exc.details.get("writeErrors", [])
            if exc.details.get("writeConcernErrors") or not all(
                e.get("code") == DUPLICATE_KEY for e in errors
            ):
                first = [{k: e.get(k) for k in ("code", "errmsg")} for e in errors[:1]]
                raise FatalError(f"{COLLECTION} insert failed: {first}") from exc
            return int(exc.details.get("nInserted", 0))
        except PyMongoError as exc:
            raise classify(exc, f"{COLLECTION} insert") from exc
        return len(documents)
