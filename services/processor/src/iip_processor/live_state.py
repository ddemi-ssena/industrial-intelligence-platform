"""Drift check and rebuild of the Redis live state from MongoDB (ADR-0003, docs/redis.md).

The state covers exactly the DONE ledger entries. Anything else is still to be retried by the
processor (its offset is not committed), and that retry applies it to Redis. The check is
read-only and tolerates a running processor; the rebuild needs the processor stopped.
"""

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from itertools import batched
from typing import Any, Final

from iip_core.processing import live_fields_from_reading
from pymongo.collection import Collection
from redis import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import OutOfMemoryError, RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError

from iip_processor.loop import FatalError
from iip_processor.persistence import DONE
from iip_processor.reconcile import copy_from_document
from iip_processor.redis_state import PROCESSOR_CLIENT, classify

CLIENT_NAME: Final = "iip-live-state"
VERSION_KEY: Final = "state:version"
FETCH_CHUNK: Final = 1_000
OLD_STATE_TTL_S: Final = 60  # a reader that just resolved the old version can still finish

# ARGV[1] is one JSON object (see `rebuild`). Every value in it is a string, so cjson cannot
# round anything. All checks and reads come before the first write. The markers of events that
# are not DONE go in the same step as the switch: their retry must count in the new version,
# which leaves them out, and never again in the old one, which may already hold them.
SWITCH_SCRIPT: Final = """#!lua
local plan = cjson.decode(ARGV[1])
local function value(key)
  local kind = redis.call('TYPE', key)['ok']
  if kind == 'string' then return 'string:' .. redis.call('GET', key) end
  return kind
end
-- The baseline compares the SHA-1 of the raw bytes, so any value, even one that is not UTF-8,
-- can match it (F-16).
local function fingerprint(key)
  local kind = redis.call('TYPE', key)['ok']
  if kind == 'string' then return 'string:' .. redis.sha1hex(redis.call('GET', key)) end
  return kind
end
local old, new = 'v' .. plan.version .. ':dashboard:', 'v' .. plan.next .. ':dashboard:'
if (redis.call('GET', 'state:version') or '1') ~= plan.version
  or fingerprint(old .. 'total_events') ~= plan.baseline then
  return 0
end
local updated = value(old .. 'last_update')
for _, key in ipairs(plan.clear) do redis.call('DEL', key) end
redis.call('SET', new .. 'total_events', plan.total)
if string.sub(updated, 1, 7) == 'string:' then
  redis.call('SET', new .. 'last_update', string.sub(updated, 8))
end
for key, pairs_list in pairs(plan.latest) do redis.call('HSET', key, unpack(pairs_list)) end
for _, id in ipairs(plan.not_done) do redis.call('DEL', 'applied:reading:' .. id) end
redis.call('SET', 'state:version', plan.next)
for _, key in ipairs(plan.expire) do redis.call('EXPIRE', key, plan.ttl) end
return 1
"""

Document = dict[str, Any]
Hash = Mapping[str, str]


# ------------------------------------------------------------------ MongoDB


@dataclass(frozen=True)
class Expected:
    """What MongoDB says the live state should be."""

    done: int
    entries: int  # every ledger entry, whatever its state
    not_done: tuple[str, ...]
    newest_ms: Mapping[str, int]  # per machine, the newest stored reading in any state
    latest: Mapping[str, Hash]  # per machine, the hash of the newest DONE reading


def read_expected(ledger: Collection[Document], readings: Collection[Document]) -> Expected:
    newest_ms: dict[str, int] = {}
    latest: dict[str, Hash] = {}
    for machine in readings.distinct("meta.machine_id"):
        cursor = readings.find({"meta.machine_id": machine}).sort("timestamp", -1)
        for chunk in batched(cursor, FETCH_CHUNK):
            newest_ms.setdefault(machine, int(live_fields_from_reading(chunk[0])["ts_ms"]))
            ids = list({doc["event_id"] for doc in chunk})
            done = {e["_id"] for e in ledger.find({"_id": {"$in": ids}, "state": DONE})}
            found = next((doc["event_id"] for doc in chunk if doc["event_id"] in done), None)
            if found is not None:
                seen = [doc for doc in chunk if doc["event_id"] == found]
                latest[machine] = live_fields_from_reading(_canonical(readings, found, seen))
                break
    return Expected(
        done=ledger.count_documents({"state": DONE}),
        entries=ledger.count_documents({}),
        not_done=tuple(str(e["_id"]) for e in ledger.find({"state": {"$ne": DONE}}, {"_id": 1})),
        newest_ms=newest_ms,
        latest=latest,
    )


def _canonical(readings: Collection[Document], event_id: str, seen: Sequence[Document]) -> Document:
    """The copy readers use: the lowest token, then the lowest `_id` (ADR-0002).

    `seen` holds the copies the sorted cursor already returned. While the processor inserts,
    the lookup by `event_id` can come back empty (F-15), so it only adds copies to them.
    """

    def order(doc: Document) -> tuple[int, Any]:
        copy = copy_from_document(doc)
        return copy.token, copy.id

    copies = {doc["_id"]: doc for doc in [*seen, *readings.find({"event_id": event_id})]}
    return min(copies.values(), key=order)


# ------------------------------------------------------------------ Redis


@dataclass(frozen=True)
class Snapshot:
    version: int
    total: str  # "string:<value>", or the Redis type of the key ("none" when it is missing)
    latest: Mapping[str, Hash | None]  # None: the key exists but is not a hash


def _text(raw: Any) -> str:
    return raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)


def _value(client: Redis, key: str) -> str:
    kind = _text(client.type(key))
    return f"string:{_text(client.get(key))}" if kind == "string" else kind


def _fingerprint(client: Redis, key: str) -> str:
    """What the switch script compares: the SHA-1 of the raw bytes, or the key's type."""
    kind = _text(client.type(key))
    if kind != "string":
        return kind
    raw = client.get(key)
    return "string:" + hashlib.sha1(raw if isinstance(raw, bytes) else b"").hexdigest()


def _latest_key(version: int, machine: str) -> str:
    return f"v{version}:machine:{machine}:latest_reading"


def read_version(client: Redis) -> int:
    found = _value(client, VERSION_KEY)
    if found == "none":
        return 1
    match = re.fullmatch(r"string:([1-9][0-9]*)", found)
    if match is None:
        raise FatalError(f"{VERSION_KEY} is not a positive integer ({found}); set it by hand")
    return int(match[1])


def read_snapshot(client: Redis, machines: Iterable[str] = ()) -> Snapshot:
    """The current version's state for every machine Redis knows, plus the ones named."""
    version = read_version(client)
    head, tail = _latest_key(version, "\n").split("\n")
    found = {
        _text(key).removeprefix(head).removesuffix(tail)
        for key in client.scan_iter(match=f"{head}*{tail}", count=1_000)
    }
    latest: dict[str, Hash | None] = {}
    for machine in sorted(found | set(machines)):
        key = _latest_key(version, machine)
        kind = _text(client.type(key))
        if kind == "hash":
            latest[machine] = {_text(k): _text(v) for k, v in client.hgetall(key).items()}
        elif kind != "none":
            latest[machine] = None
    return Snapshot(version, _value(client, f"v{version}:dashboard:total_events"), latest)


# ------------------------------------------------------------------ drift check


@dataclass(frozen=True)
class Report:
    redis: Snapshot
    expected: Expected
    drift: tuple[str, ...]


INT64: Final = range(-(2**63), 2**63)


def _integer(text: str | None) -> int | None:
    """Only what Redis itself treats as an integer: no sign on 0, no leading zero, 64 bits.
    Redis refuses `INCR` on anything else, so it must count as drift (F-16)."""
    if text is None or not re.fullmatch(r"0|-?[1-9][0-9]{0,18}", text):
        return None
    value = int(text)
    return value if value in INT64 else None


def total_of(snapshot: Snapshot) -> int | None:
    """The counter; 0 when it is missing, None when it is not an integer."""
    if snapshot.total == "none":
        return 0
    return _integer(snapshot.total.removeprefix("string:"))


def compare(before: Snapshot, expected: Expected, after: Snapshot) -> list[str]:
    """Every drift, as one line each. Reads happen in argument order, and the processor applies
    to Redis after the ledger claim and before DONE. So at any moment DONE <= applied <= all
    entries, and an event in flight never looks like drift."""
    problems = []
    total_before, total_after = total_of(before), total_of(after)
    if total_after is None:
        problems.append(f"total_events is not an integer ({after.total})")
    elif total_after < expected.done:
        problems.append(f"total_events {total_after} is below the {expected.done} DONE events")
    if total_before is not None and total_before > expected.entries:
        problems.append(f"total_events {total_before} is above the {expected.entries} events")

    for machine in sorted(set(before.latest) | set(after.latest) | set(expected.latest)):
        what = f"latest_reading of {machine}"
        want = expected.latest.get(machine)
        if machine in after.latest:
            have = after.latest[machine]
            have_ms = _integer(have.get("ts_ms")) if have is not None else None
            if have is None or have_ms is None:
                problems.append(f"{what} is unreadable (wrong type or no integer ts_ms)")
                continue
            if want is not None and have_ms < int(want["ts_ms"]):
                problems.append(
                    f"{what} is {have.get('timestamp')}, older than the newest DONE reading "
                    f"{want['timestamp']}"
                )
            # One machine has one event per timestamp (ADR-0004), so either field names the event;
            # a wrong `event_id` must not hide the other fields (F-13).
            elif (
                want is not None
                and have != want
                and (have_ms == int(want["ts_ms"]) or have.get("event_id") == want["event_id"])
            ):
                names = sorted(k for k in {*have, *want} if have.get(k) != want.get(k))
                problems.append(f"{what} differs from MongoDB in {', '.join(names)}")
        elif want is not None:
            problems.append(f"{what} is missing")

        first = before.latest.get(machine)
        first_ms = _integer(first.get("ts_ms")) if first is not None else None
        newest = expected.newest_ms.get(machine)
        if first is not None and first_ms is not None and (newest is None or first_ms > newest):
            problems.append(f"{what} is {first.get('timestamp')}, newer than any stored reading")
    return problems


def check(client: Redis, load: Callable[[], Expected]) -> Report:
    before = read_snapshot(client)
    expected = load()
    after = read_snapshot(client, expected.latest)
    if after.version != before.version:
        raise FatalError("state:version changed during the check (a rebuild ran); run it again")
    return Report(after, expected, tuple(compare(before, expected, after)))


# ------------------------------------------------------------------ rebuild


def _require_stopped(client: Redis, db: int) -> None:
    for other in client.client_list():
        if other.get("name") == PROCESSOR_CLIENT and other.get("db") == str(db):
            raise FatalError(
                "a processor is connected to Redis; stop iip-processor before a rebuild "
                "(nothing was changed)"
            )


def _flat(fields: Hash) -> Sequence[str]:
    return [part for item in fields.items() for part in item]


def rebuild(client: Redis, db: int, load: Callable[[], Expected]) -> Snapshot:
    """Write the state `load` returns as the next version and switch to it, in one script.
    Returns the replaced state. Raises `FatalError` without changing anything when a processor
    is connected, or when the counter or the version moved while `load` ran."""
    previous = read_snapshot(client)
    baseline = _fingerprint(client, f"v{previous.version}:dashboard:total_events")
    _require_stopped(client, db)
    expected = load()
    _require_stopped(client, db)

    version, following = previous.version, previous.version + 1
    old = f"v{version}:dashboard:"
    plan = {
        "version": str(version),
        "next": str(following),
        "baseline": baseline,
        "total": str(expected.done),
        "latest": {_latest_key(following, m): _flat(f) for m, f in expected.latest.items()},
        "not_done": expected.not_done,
        # Normally nothing: only a pointer that was moved back by hand leaves keys here.
        "clear": [_text(k) for k in client.scan_iter(match=f"v{following}:*", count=1_000)],
        "expire": [old + "total_events", old + "last_update"]
        + [_latest_key(version, m) for m in previous.latest],
        "ttl": str(OLD_STATE_TTL_S),
    }
    try:
        switched = client.eval(SWITCH_SCRIPT, 0, json.dumps(plan))
    except (RedisConnectionError, RedisTimeoutError) as exc:
        raise FatalError(
            f"the switch to version {following} has an unknown outcome ({type(exc).__name__}); "
            "run iip-live-state to see the current version. Rebuilding again is safe"
        ) from exc
    except OutOfMemoryError as exc:
        raise FatalError("Redis is full (maxmemory, noeviction); nothing was changed") from exc
    except RedisError as exc:
        raise classify(exc, "rebuild switch") from exc
    if switched != 1:
        raise FatalError(
            "the live state changed during the rebuild; stop iip-processor and run it again "
            "(nothing was changed)"
        )
    return previous
