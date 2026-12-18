"""Reconciliation of `sensor_readings` against the ADR-0002 guarantee.

Detection is read-only: duplicate groups (more than one physical copy of an `event_id`),
classified as identical or conflicting, plus DONE ledger entries without any copy. Repair
deletes only the planned non-canonical copies of identical groups, each by its `_id`. The
canonical copy is the lowest `token`, then the lowest `_id`, and is never matched by a delete
filter, so every event keeps at least one copy even while a processor is writing.
"""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from pymongo.collection import Collection
from pymongo.errors import PyMongoError

from iip_processor.loop import FatalError
from iip_processor.mongo_store import classify
from iip_processor.persistence import DONE

IDENTICAL: Final = "identical"
CONFLICT: Final = "conflict"
FETCH_CHUNK: Final = 1_000

Document = dict[str, Any]


# ------------------------------------------------------------------ pure planning


@dataclass(frozen=True)
class Copy:
    """One physical copy: its MongoDB `_id`, its fencing token and every other field."""

    id: Any  # an ObjectId in MongoDB; only its ordering is used
    token: int
    payload: Mapping[str, object]


@dataclass(frozen=True)
class Group:
    event_id: str
    copies: tuple[Copy, ...]
    kind: str
    canonical: Copy

    @property
    def tokens(self) -> list[int]:
        return sorted(c.token for c in self.copies)


@dataclass(frozen=True)
class DeleteOp:
    filter: dict[str, object]
    expected: int  # how many copies the filter matched when the plan was made


def copy_from_document(doc: Mapping[str, Any]) -> Copy:
    token = doc.get("token")
    if isinstance(token, bool) or not isinstance(token, int):
        raise ValueError(f"copy {doc.get('_id')!r} has a non-integer token {token!r}")
    payload = {k: v for k, v in doc.items() if k not in ("_id", "token")}
    return Copy(doc["_id"], token, payload)


def plan(copies_by_event: Mapping[str, Sequence[Copy]]) -> list[Group]:
    """Groups of more than one copy, in `event_id` order, with their canonical copy."""
    groups = []
    for event_id in sorted(copies_by_event):
        copies = tuple(copies_by_event[event_id])
        if len(copies) < 2:
            continue
        canonical = min(copies, key=lambda c: (c.token, c.id))
        same = all(c.payload == canonical.payload for c in copies)
        groups.append(Group(event_id, copies, IDENTICAL if same else CONFLICT, canonical))
    return groups


def repair_ops(group: Group) -> list[DeleteOp]:
    """The deletes that leave only the canonical copy; none for a conflict group.

    Each op names one planned copy by `{event_id, token, _id}`, so a copy that arrives after
    the plan can never match a delete, whatever its token (F-06).
    """
    if group.kind != IDENTICAL:
        return []
    others = sorted(
        (c for c in group.copies if c.id != group.canonical.id), key=lambda c: (c.token, c.id)
    )
    return [
        DeleteOp({"event_id": group.event_id, "token": c.token, "_id": c.id}, 1) for c in others
    ]


# ------------------------------------------------------------------ MongoDB


@dataclass(frozen=True)
class Totals:
    readings: int
    distinct_event_ids: int


@dataclass(frozen=True)
class RepairResult:
    deleted: int = 0
    verified_groups: int = 0
    unverified_groups: int = 0  # a copy arrived meanwhile; the next run picks the group up


def _chunks(items: Sequence[str], size: int = FETCH_CHUNK) -> Iterator[Sequence[str]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def totals(readings: Collection[Document]) -> Totals:
    try:
        count = readings.count_documents({})
        distinct = list(
            readings.aggregate(
                [{"$group": {"_id": "$event_id"}}, {"$count": "n"}], allowDiskUse=True
            )
        )
    except PyMongoError as exc:
        raise classify(exc, "sensor_readings totals") from exc
    return Totals(count, distinct[0]["n"] if distinct else 0)


def find_groups(readings: Collection[Document]) -> list[Group]:
    """Every duplicate group. Ids are found first, so only duplicated copies are fetched."""
    try:
        ids = [
            str(row["_id"])
            for row in readings.aggregate(
                [
                    {"$group": {"_id": "$event_id", "n": {"$sum": 1}}},
                    {"$match": {"n": {"$gt": 1}}},
                    {"$sort": {"_id": 1}},
                ],
                allowDiskUse=True,
            )
        ]
        copies: dict[str, list[Copy]] = {}
        for chunk in _chunks(ids):
            for doc in readings.find({"event_id": {"$in": list(chunk)}}):
                copies.setdefault(doc["event_id"], []).append(copy_from_document(doc))
    except PyMongoError as exc:
        raise classify(exc, "sensor_readings duplicate scan") from exc
    return plan(copies)


def done_without_copy(ledger: Collection[Document], readings: Collection[Document]) -> int:
    """DONE ledger entries with no copy at all: a broken guarantee if ever non-zero."""
    missing = 0
    try:
        done = [str(e["_id"]) for e in ledger.find({"state": DONE}, {"_id": 1})]
        for chunk in _chunks(done):
            present = set(readings.distinct("event_id", {"event_id": {"$in": list(chunk)}}))
            missing += sum(1 for i in chunk if i not in present)
    except PyMongoError as exc:
        raise classify(exc, "ingest_ledger DONE check") from exc
    return missing


def repair(readings: Collection[Document], groups: Sequence[Group]) -> RepairResult:
    """Delete the non-canonical copies of identical groups, then confirm what remains."""
    deleted = verified = unverified = 0
    for group in groups:
        try:
            for op in repair_ops(group):
                count = readings.delete_many(op.filter).deleted_count
                deleted += count
                if count > op.expected:
                    raise FatalError(
                        f"delete {op.filter} removed {count} copies, expected at most "
                        f"{op.expected}; stopping (deleted so far: {deleted})"
                    )
            if group.kind != IDENTICAL:
                continue
            remaining = [d["_id"] for d in readings.find({"event_id": group.event_id}, {"_id": 1})]
        except PyMongoError as exc:
            raise classify(exc, f"repair of {group.event_id}") from exc
        if group.canonical.id not in remaining:
            raise FatalError(f"canonical copy of {group.event_id} is missing after repair")
        if remaining == [group.canonical.id]:
            verified += 1
        else:
            unverified += 1
    return RepairResult(deleted, verified, unverified)
