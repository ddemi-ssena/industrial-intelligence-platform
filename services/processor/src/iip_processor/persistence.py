"""The ADR-0002 ledger protocol for one batch: claim, insert, PERSISTED, Redis apply, DONE.

MongoDB access sits behind `ReadingBackend`, one bulk call per step, so crash and lost-ack
behavior is tested with an in-memory fake. Every step is safe to repeat: a retried batch
re-claims its own leases (same owner) and inserts only where no copy exists.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Protocol

from iip_core.events import SensorEvent
from iip_core.processing import reading_document

from iip_processor.loop import PersistResult, TransientError

CLAIMED: Final = "CLAIMED"
PERSISTED: Final = "PERSISTED"
DONE: Final = "DONE"


@dataclass(frozen=True)
class Claim:
    """A ledger entry as it stands after a claim attempt."""

    state: str
    owner: str
    token: int
    fresh: bool = False  # created by this claim, so no copy can exist yet


class ReadingBackend(Protocol):
    def claim(self, ids: Sequence[str], owner: str) -> dict[str, Claim]:
        """Claim every id that is not DONE and whose lease expired or is already `owner`'s;
        return the entry for every id, claimed or not."""
        ...

    def existing(self, ids: Sequence[str]) -> set[str]:
        """The ids that already have at least one copy in `sensor_readings`."""
        ...

    def insert(self, documents: Sequence[dict[str, object]]) -> None:
        """Insert with journaled acknowledgement; a timeout raises and means outcome unknown."""
        ...

    def mark_persisted(self, claims: Mapping[str, Claim]) -> set[str]:
        """Set PERSISTED where `{owner, token}` still match; return the ids that matched."""
        ...

    def mark_done(self, claims: Mapping[str, Claim]) -> set[str]:
        """Set DONE where `{owner, token}` still match; return the ids that matched."""
        ...

    def release(self, claims: Mapping[str, Claim]) -> None:
        """End the leases where `{owner, token}` still match, so another owner can claim now."""
        ...


class LiveState(Protocol):
    def apply(self, events: Sequence[SensorEvent]) -> int:
        """Apply each event to the Redis live state at most once (per-event marker); return how
        many were newly applied. Raises `TransientError` (retry) or `FatalError` (stop)."""
        ...


class LedgerStore:
    """The processor's `ReadingStore`: one owner identity per process run."""

    def __init__(self, backend: ReadingBackend, owner: str, live: LiveState) -> None:
        self._backend = backend
        self.owner = owner
        self._live = live

    def persist(self, events: Sequence[SensorEvent]) -> PersistResult:
        return persist(events, self._backend, self.owner, self._live)


def _fenced(
    backend: ReadingBackend, what: str, claims: Mapping[str, Claim], matched: set[str]
) -> None:
    lost = sorted(set(claims) - matched)
    if lost:
        # Give back what is still ours, so the new owner is not blocked by our leases (F-06).
        if matched:
            backend.release({i: claims[i] for i in matched})
        raise TransientError(f"{what}: {len(lost)} claims were taken over (e.g. {lost[0]})")


def persist(
    events: Sequence[SensorEvent], backend: ReadingBackend, owner: str, live: LiveState
) -> PersistResult:
    """Apply claim -> insert -> PERSISTED -> Redis apply -> DONE to a batch. Raises
    `TransientError` when any event is leased by another processor or loses its claim, or when
    Redis is unavailable, so the whole batch is retried."""
    unique = {event.event_id: event for event in events}  # same id, same payload (ADR-0004)
    if not unique:
        return PersistResult()
    claims = backend.claim(list(unique), owner)
    missing = [i for i in unique if i not in claims]
    if missing:
        raise TransientError(f"claim returned no ledger entry for {missing[0]}")

    already_done = [i for i in unique if claims[i].state == DONE]
    held = [i for i in unique if claims[i].state != DONE and claims[i].owner != owner]
    if held:
        # Release this call's own claims before backing off. Kept, they would be re-claimed
        # (and their lease extended) on every retry, so two processors that split a batch
        # would block each other forever (F-06).
        mine = {i: c for i, c in claims.items() if c.state == CLAIMED and c.owner == owner}
        if mine:
            backend.release(mine)
        raise TransientError(
            f"{len(held)} events are leased by another processor (e.g. {held[0]} by "
            f"{claims[held[0]].owner})"
        )
    ours = {i: claims[i] for i in unique if claims[i].state != DONE}
    if not ours:
        return PersistResult(already_done=len(already_done))

    takeovers = [i for i, claim in ours.items() if not claim.fresh]
    present = backend.existing(takeovers) if takeovers else set()
    documents = [
        reading_document(unique[i], claim.token) for i, claim in ours.items() if i not in present
    ]
    if documents:
        backend.insert(documents)
    _fenced(backend, "mark PERSISTED", ours, backend.mark_persisted(ours))
    # Redis between PERSISTED and DONE (ADR-0002 step 4): a crash here leaves the events
    # PERSISTED, and the retry's apply is a no-op for every event the markers already cover.
    applied = live.apply([unique[i] for i in ours])
    _fenced(backend, "mark DONE", ours, backend.mark_done(ours))
    return PersistResult(len(documents), len(present), len(already_done), applied)
