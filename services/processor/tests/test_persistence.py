"""Crash, lost-ack and late-write injection for the ADR-0002 ledger protocol, on a fake backend.

The fake follows the MongoDB backend's contract: a claim succeeds when the entry is new, or not
DONE and either its lease expired or `owner` already holds it; marks are fenced on
`{owner, token}`. It also stands in for the Redis live state: `apply` sets a per-event marker and
counts each event at most once, as the Lua script does. A "crash" applies a step and then
raises, as a process dying right after the write was acknowledged would.
"""

import contextlib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import pytest
from iip_core import events as ev
from iip_core.processing import reading_document
from iip_processor import loop as lp
from iip_processor.persistence import CLAIMED, DONE, PERSISTED, Claim, LedgerStore, persist

LEASE_S = 60.0
A = "host:1:aaaaaaaa"
B = "host:2:bbbbbbbb"


class CrashError(Exception):
    """The process died after this step's write was applied."""


def _event(second: int) -> ev.SensorEvent:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 2.25)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1.0))
    return ev.build_event(f"2020-02-01 00:00:{second:02d}", values)


EVENTS = [_event(0), _event(10), _event(20)]


@dataclass
class FakeBackend:
    now: float = 0.0
    ledger: dict[str, dict[str, Any]] = field(default_factory=dict)
    copies: list[dict[str, object]] = field(default_factory=list)
    crash_after: str | None = None  # "claim", "insert", "persisted", "apply" or "done"
    lost_ack: bool = False  # insert applies, then reports a timeout
    before_insert: Callable[[], None] | None = None  # runs once, e.g. another processor
    calls: list[str] = field(default_factory=list)
    markers: set[str] = field(default_factory=set)  # Redis `applied:reading:<id>`
    total_events: int = 0  # Redis `dashboard:total_events`
    redis_down: bool = False

    def _step(self, name: str) -> None:
        self.calls.append(name)
        if self.crash_after == name:
            self.crash_after = None
            raise CrashError(name)

    def claim(self, ids: Sequence[str], owner: str) -> dict[str, Claim]:
        result = {}
        for i in ids:
            entry = self.ledger.get(i)
            fresh = entry is None
            if entry is None:
                entry = self.ledger[i] = {"token": 0, "persisted_token": None}
            claimable = fresh or (
                entry["state"] != DONE
                and (entry["lease_until"] < self.now or entry["owner"] == owner)
            )
            if claimable:
                entry.update(
                    state=CLAIMED,
                    owner=owner,
                    token=entry["token"] + 1,
                    lease_until=self.now + LEASE_S,
                )
            result[i] = Claim(entry["state"], entry["owner"], entry["token"], fresh)
        self._step("claim")
        return result

    def existing(self, ids: Sequence[str]) -> set[str]:
        self.calls.append("existing")
        return {str(c["event_id"]) for c in self.copies} & set(ids)

    def insert(self, documents: Sequence[dict[str, object]]) -> None:
        if self.before_insert is not None:
            hook, self.before_insert = self.before_insert, None
            hook()
        self.copies.extend(dict(d) for d in documents)
        if self.lost_ack:
            self.lost_ack = False
            self.calls.append("insert")
            raise lp.TransientError("NetworkTimeout: outcome unknown")
        self._step("insert")

    def _mark(self, claims: Mapping[str, Claim], state: str) -> set[str]:
        matched = set()
        for i, claim in claims.items():
            entry = self.ledger[i]
            if (entry["owner"], entry["token"]) == (claim.owner, claim.token):
                entry["state"] = state
                if state == PERSISTED:
                    entry["persisted_token"] = claim.token
                matched.add(i)
        return matched

    def mark_persisted(self, claims: Mapping[str, Claim]) -> set[str]:
        matched = self._mark(claims, PERSISTED)
        self._step("persisted")
        return matched

    def mark_done(self, claims: Mapping[str, Claim]) -> set[str]:
        matched = self._mark(claims, DONE)
        self._step("done")
        return matched

    def apply(self, events: Sequence[ev.SensorEvent]) -> int:
        if self.redis_down:
            self.calls.append("apply")
            raise lp.TransientError("apply Redis live state: Redis unavailable")
        new = {e.event_id for e in events} - self.markers
        self.markers |= new
        self.total_events += len(new)
        self._step("apply")
        return len(new)

    def release(self, claims: Mapping[str, Claim]) -> None:
        self.calls.append("release")
        for i, claim in claims.items():
            entry = self.ledger[i]
            if (entry["owner"], entry["token"]) == (claim.owner, claim.token):
                entry["lease_until"] = self.now - 0.001

    # assertions
    def copies_of(self, event_id: str) -> list[dict[str, object]]:
        return [c for c in self.copies if c["event_id"] == event_id]

    def assert_all_done(self, events: Sequence[ev.SensorEvent], copies: int = 1) -> None:
        assert self.total_events == len(self.markers)  # never counted twice
        for event in events:
            assert self.ledger[event.event_id]["state"] == DONE
            assert event.event_id in self.markers
            found = self.copies_of(event.event_id)
            assert len(found) == copies
            payloads = [{k: v for k, v in c.items() if k != "token"} for c in found]
            assert all(p == payloads[0] for p in payloads)
            assert payloads[0] == {
                k: v for k, v in reading_document(event, 1).items() if k != "token"
            }


def test_fresh_batch_is_inserted_once_and_marked_done() -> None:
    backend = FakeBackend()
    result = persist(EVENTS, backend, A, backend)

    assert result == lp.PersistResult(inserted=3, applied=3)
    # no copy check when fresh; Redis is applied between PERSISTED and DONE
    assert backend.calls == ["claim", "insert", "persisted", "apply", "done"]
    backend.assert_all_done(EVENTS)
    assert all(backend.ledger[e.event_id]["persisted_token"] == 1 for e in EVENTS)


@pytest.mark.parametrize("step", ["claim", "insert", "persisted", "apply", "done"])
def test_crash_after_each_step_then_another_processor_finishes(step: str) -> None:
    backend = FakeBackend(crash_after=step)
    with pytest.raises(CrashError):
        persist(EVENTS, backend, A, backend)

    if step == "done":  # DONE was written before the crash: redelivery skips everything
        assert persist(EVENTS, backend, B, backend) == lp.PersistResult(already_done=3)
    else:
        with pytest.raises(lp.TransientError, match="leased by another processor"):
            persist(EVENTS, backend, B, backend)  # A's lease is still live
        backend.now += LEASE_S + 1
        result = persist(EVENTS, backend, B, backend)
        copied = step in ("insert", "persisted", "apply")
        assert result == lp.PersistResult(
            inserted=0 if copied else 3,
            skipped_existing=3 if copied else 0,
            applied=0 if step == "apply" else 3,  # A's apply already counted them
        )
        assert all(backend.ledger[e.event_id]["token"] == 2 for e in EVENTS)
    backend.assert_all_done(EVENTS)


@pytest.mark.parametrize("step", ["claim", "insert", "persisted", "apply", "done"])
def test_same_process_retry_after_a_failed_step_needs_no_lease_wait(step: str) -> None:
    backend = FakeBackend(crash_after=step)
    with pytest.raises(CrashError):
        persist(EVENTS, backend, A, backend)
    result = persist(EVENTS, backend, A, backend)
    assert result.inserted + result.skipped_existing + result.already_done == 3
    backend.assert_all_done(EVENTS)


def test_lost_insert_ack_is_retried_without_a_second_copy() -> None:
    backend = FakeBackend(lost_ack=True)
    with pytest.raises(lp.TransientError, match="outcome unknown"):
        persist(EVENTS, backend, A, backend)
    assert all(backend.ledger[e.event_id]["state"] == CLAIMED for e in EVENTS)

    assert persist(EVENTS, backend, A, backend) == lp.PersistResult(skipped_existing=3, applied=3)
    backend.assert_all_done(EVENTS)


def test_late_write_by_a_stale_owner_leaves_identical_copies_and_is_fenced() -> None:
    backend = FakeBackend()

    def b_takes_over() -> None:  # A stalls past its lease; B claims and finishes first
        backend.now += LEASE_S + 1
        assert persist(EVENTS, backend, B, backend) == lp.PersistResult(inserted=3, applied=3)

    backend.before_insert = b_takes_over
    with pytest.raises(lp.TransientError, match="mark PERSISTED: 3 claims were taken over"):
        persist(EVENTS, backend, A, backend)

    backend.assert_all_done(EVENTS, copies=2)
    for event in EVENTS:
        assert sorted(int(str(c["token"])) for c in backend.copies_of(event.event_id)) == [1, 2]
        entry = backend.ledger[event.event_id]
        assert (entry["owner"], entry["persisted_token"]) == (B, 2)
    assert persist(EVENTS, backend, A, backend) == lp.PersistResult(already_done=3)


def test_live_foreign_lease_blocks_the_batch_until_it_expires() -> None:
    backend = FakeBackend()
    backend.claim([EVENTS[1].event_id], B)  # B holds one event and stalls

    with pytest.raises(lp.TransientError, match=f"by {B}"):
        persist(EVENTS, backend, A, backend)
    assert backend.copies == []

    backend.now += LEASE_S + 1
    assert persist(EVENTS, backend, A, backend) == lp.PersistResult(inserted=3, applied=3)
    backend.assert_all_done(EVENTS)


def test_done_redelivery_writes_nothing() -> None:
    backend = FakeBackend()
    persist(EVENTS, backend, A, backend)
    backend.calls.clear()
    tokens = {i: e["token"] for i, e in backend.ledger.items()}

    assert persist(EVENTS, backend, B, backend) == lp.PersistResult(already_done=3)
    assert backend.calls == ["claim"]
    assert {i: e["token"] for i, e in backend.ledger.items()} == tokens
    backend.assert_all_done(EVENTS)


def test_partly_done_batch_only_writes_the_rest() -> None:
    backend = FakeBackend()
    persist(EVENTS[:1], backend, A, backend)
    assert persist(EVENTS, backend, A, backend) == lp.PersistResult(
        inserted=2, already_done=1, applied=2
    )
    backend.assert_all_done(EVENTS)


def test_in_batch_duplicate_is_claimed_and_stored_once() -> None:
    backend = FakeBackend()
    result = persist([EVENTS[0], EVENTS[0], EVENTS[1]], backend, A, backend)
    assert result == lp.PersistResult(inserted=2, applied=2)
    backend.assert_all_done(EVENTS[:2])
    assert backend.ledger[EVENTS[0].event_id]["token"] == 1


def test_empty_batch_touches_nothing() -> None:
    backend = FakeBackend()
    assert persist([], backend, A, backend) == lp.PersistResult()
    assert backend.calls == []


def test_a_claim_result_without_the_id_is_retried() -> None:
    class Forgetful(FakeBackend):
        def claim(self, ids: Sequence[str], owner: str) -> dict[str, Claim]:
            return {}

    with pytest.raises(lp.TransientError, match="no ledger entry"):
        persist(EVENTS, Forgetful(), A, Forgetful())


def test_ledger_store_uses_its_owner() -> None:
    backend = FakeBackend()
    LedgerStore(backend, A, backend).persist(EVENTS)
    assert {e["owner"] for e in backend.ledger.values()} == {A}


# ------------------------------------------------------------------ F-06: split batches


def test_split_batch_releases_own_claims_so_the_other_processor_finishes() -> None:
    backend = FakeBackend()
    backend.claim([EVENTS[1].event_id], B)  # B holds one id of the batch

    with pytest.raises(lp.TransientError, match=f"by {B}"):
        persist(EVENTS, backend, A, backend)
    assert backend.calls[-1] == "release"
    assert all(
        backend.ledger[e.event_id]["lease_until"] < backend.now for e in (EVENTS[0], EVENTS[2])
    )

    no_wait = persist(EVENTS, backend, B, backend)  # no lease wait
    assert no_wait == lp.PersistResult(inserted=3, applied=3)
    backend.assert_all_done(EVENTS)
    assert persist(EVENTS, backend, A, backend) == lp.PersistResult(already_done=3)


def test_two_processors_retrying_a_split_batch_make_progress() -> None:
    backend = FakeBackend()
    backend.claim([EVENTS[0].event_id], A)
    backend.claim([EVENTS[1].event_id, EVENTS[2].event_id], B)  # the batch is split

    done: dict[str, lp.PersistResult] = {}
    for _ in range(20):  # alternate retries, 30 s (the backoff cap) apart
        for owner in (A, B):
            if owner not in done:
                with contextlib.suppress(lp.TransientError):
                    done[owner] = persist(EVENTS, backend, owner, backend)
        backend.now += 30.0
        if len(done) == 2:
            break
    assert len(done) == 2, "split batch never completed"
    assert backend.now <= 60.0
    backend.assert_all_done(EVENTS)


def test_fencing_loss_releases_the_claims_still_held() -> None:
    backend = FakeBackend()

    def b_takes_one() -> None:  # B takes over one id after A's lease on it expired
        entry = backend.ledger[EVENTS[0].event_id]
        entry["lease_until"] = backend.now - 1
        backend.claim([EVENTS[0].event_id], B)

    backend.before_insert = b_takes_one
    with pytest.raises(lp.TransientError, match="mark PERSISTED: 1 claims were taken over"):
        persist(EVENTS, backend, A, backend)
    assert backend.calls[-1] == "release"
    for event in EVENTS[1:]:
        assert backend.ledger[event.event_id]["lease_until"] < backend.now
    # B finishes at once: its own id plus A's released ones (copies exist, so no re-insert).
    assert persist(EVENTS, backend, B, backend) == lp.PersistResult(skipped_existing=3, applied=3)
    backend.assert_all_done(EVENTS)


def test_redis_down_leaves_the_batch_persisted_but_not_done_until_a_retry() -> None:
    backend = FakeBackend(redis_down=True)
    with pytest.raises(lp.TransientError, match="Redis unavailable"):
        persist(EVENTS, backend, A, backend)
    assert backend.calls == ["claim", "insert", "persisted", "apply"]  # no DONE
    assert all(backend.ledger[e.event_id]["state"] == PERSISTED for e in EVENTS)
    assert backend.total_events == 0

    backend.redis_down = False
    assert persist(EVENTS, backend, A, backend) == lp.PersistResult(skipped_existing=3, applied=3)
    backend.assert_all_done(EVENTS)
    assert backend.total_events == 3


def test_crash_between_apply_and_done_applies_once_on_retry() -> None:
    backend = FakeBackend(crash_after="apply")
    with pytest.raises(CrashError):
        persist(EVENTS, backend, A, backend)
    assert backend.total_events == 3
    assert all(backend.ledger[e.event_id]["state"] == PERSISTED for e in EVENTS)

    assert persist(EVENTS, backend, A, backend) == lp.PersistResult(skipped_existing=3)
    backend.assert_all_done(EVENTS)
    assert backend.total_events == 3  # the markers made the second apply a no-op


def test_only_this_owners_not_done_events_are_applied() -> None:
    backend = FakeBackend()
    persist(EVENTS[:1], backend, A, backend)
    applied: list[list[str]] = []
    original = backend.apply

    def spy(events: Sequence[ev.SensorEvent]) -> int:
        applied.append([e.event_id for e in events])
        return original(events)

    backend.apply = spy  # type: ignore[method-assign]
    persist([EVENTS[0], EVENTS[1], EVENTS[1], EVENTS[2]], backend, A, backend)
    assert applied == [[EVENTS[1].event_id, EVENTS[2].event_id]]  # DONE and duplicates skipped
