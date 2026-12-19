# ADR-0003: Redis as derived, rebuildable live state

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

The dashboard needs fast access to the latest reading, current health status, counters and summaries. Redis is ideal for this, but it is a cache. If counters are updated non-idempotently, retries inflate them. If Redis is treated as a database, history could be lost.

## Decision

- **MongoDB is the source of truth.** Redis holds only state that can be recomputed from MongoDB, and history is never read from Redis.
- **Idempotent apply in one Lua script.** Redis runs a script atomically, so no other command interleaves. The script:
  1. runs `SET applied:reading:{event_id} 1 NX EX 86400`, and if the marker already exists, returns without changing anything;
  2. increments the counters;
  3. updates the latest-reading hash **only if the event's timestamp is newer**;
  4. refreshes the status key's heartbeat TTL;
  5. publishes a delta on the `live:events` pub/sub channel.
- **Status is a heartbeat** (decided 2026-12-18, feature 8a). Every applied reading sets `machine:<id>:status` to `online` with a 60 s TTL; an absent key means `offline`. Health levels (healthy, warning, failing) are not defined yet: they need anomalies (feature 19) and failure records (feature 9).
- **Versioned keys.** Every derived key lives under `v{n}:`, where `n` is read from `state:version` (missing means 1). The apply script only reads the pointer; the rebuild (`iip-live-state --rebuild`) writes the next version and switches it. Markers are not versioned.
- **Marker TTL (24 h)** only needs to cover the window between the Redis apply and the ledger reaching `DONE` (ADR-0002). Worst case is ~100–170 MB during a full backfill; backfill mode may shorten it.
- **`maxmemory 512mb` with `noeviction`.** When full, Redis rejects writes instead of silently evicting keys. Evicting idempotency markers would break duplicate protection.
- **Redis unavailable:** the processor pauses the partition without committing offsets. The API falls back to MongoDB aggregations and reports `redis: degraded`.
- **Rebuild:**
  - With the processor stopped, `iip-live-state --rebuild` (feature 8b) computes the state from MongoDB. One Lua script then writes the next `v{n}:*` keys and switches the pointer key `state:version`, so a partial state is never visible.
  - The state covers exactly the DONE ledger entries. The same script deletes the markers of all other entries, so their retry counts each of them once.
  - A drift check (`iip-live-state`) compares Redis with MongoDB and only *alerts* (exit code 3). It tolerates a running processor and is meant to run periodically; until a scheduler exists it is run by hand.

## Consequences

- Live reads are fast, and losing Redis never loses data.
- Rebuilding is an operational procedure (processor stopped), not an online one. That is documented as a deliberate simplification.

## Plain-language summary

Redis is the whiteboard in the control room: quick to glance at. MongoDB is the logbook: slower, but permanent. If the whiteboard is wiped or smudged, we rewrite it from the logbook.

Before adding an event to a counter, the script leaves a sticky note saying "event X already counted", and the note and the count are written together in one step. Counting the same event twice is therefore impossible, even if the processor retries.

## How to explain this in an interview

> "Redis holds derived state only. Updates are atomic Lua scripts keyed by event ID, so retries are no-ops. I use `noeviction` so markers are never silently dropped.
> Mongo is authoritative, and Redis can be rebuilt from it with an atomic version switch."
