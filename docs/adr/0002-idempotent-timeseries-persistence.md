# ADR-0002: Idempotent persistence into a MongoDB time series collection

- **Status:** Accepted. The open item (the delete spike) was resolved on 2026-12-18; see the
  [time series delete spike](../reports/timeseries-delete-spike.md).
- **Date:** 2026-12-15

## Context

The Kafka → processor path is **at-least-once**, so the same event can be delivered more than once:

- after a crash before the offset commit;
- during a consumer rebalance;
- during a replay.

The assignment requires that duplicates never create duplicate *logical* readings and never inflate counters.

`sensor_readings` must be a **time series collection**. The MongoDB manual (time series limitations page, read 2026-12-15) states:

| Constraint | Effect on us |
|---|---|
| Unique indexes are not supported | Cannot enforce one document per `event_id` |
| No writes inside multi-document transactions | The ledger update and the reading insert can never be atomic |
| Updates may match and modify only the `metaField`; `upsert: true` is not allowed | No conditional insert ("insert only if token ≥ x") |
| Schema validators are not supported (measured on 8.0.40: `createCollection` and `collMod` both reject `validator`) | The reading shape is enforced in code on the single write path ([docs/mongodb.md](../mongodb.md)) |
| Deletes with arbitrary filters | Not documented. **Measured on 8.0.40:** `delete_one` and `delete_many` filtered on `event_id` + `token` remove exactly the targeted copies ([spike](../reports/timeseries-delete-spike.md)) |

Timeout semantics (MongoDB and PyMongo docs, read 2026-12-15):

- A client timeout (`timeoutMS` / CSOT) may leave the operation partially completed on the server.
- `socketTimeoutMS` only stops the client waiting.
- `maxTimeMS` interrupts only at interrupt points, and inserts may have been applied.
- `wtimeout` never undoes a successful write.
- **No timeout cancels a write reliably.**

## Decision

**Layer 1: partition ownership.**
- Messages are keyed by `machine_id`. One consumer owns a partition at a time and processes it sequentially, so in steady state the same `event_id` is never processed concurrently.
- Cooperative-sticky assignment and an `on_revoke` handler commit before a partition is released.
- Rule: never change the partition count of `sensor.raw` without draining it first.

**Layer 2: a lease plus fencing token in the regular collection `ingest_ledger`:**
`{_id: event_id, state: CLAIMED|PERSISTED|DONE, owner, token, lease_until, persisted_token}`

1. **Claim.** An atomic upsert takes the lease when the event is new or its lease has expired.
   - It sets `lease_until = $$NOW + 60s` (server clock) and increments `token`.
   - A DuplicateKey error means someone else holds a live lease, or the event is further along.
   - Refinement (feature 7b): the owner already holding a live lease may claim again, which takes
     the next token. After an unknown-outcome insert, the same sequential process retries at
     once instead of waiting 60 s for its own lease. The takeover's copy check prevents a second
     insert, unless the abandoned write lands late; that leaves identical copies, exactly like
     the cross-owner late write below.
   - Implementation note (measured on 8.0.40): MongoDB rejects `$expr` in an upsert's filter
     (code 224). The filter therefore excludes only `DONE`, and the lease rule is a `$cond` in
     the pipeline update; an entry that is not claimable is rewritten unchanged. A DuplicateKey
     error then means `DONE`, and a foreign live lease shows up in the follow-up read instead.
   - A batch that meets a foreign live lease, or loses a fencing check, releases the claims it
     still holds before backing off. Otherwise the same-owner reclaim would extend them on every
     retry, and two processors splitting one batch would block each other forever.
2. **Insert the reading.**
   - Fresh claim: insert directly.
   - Takeover claim: check whether a copy exists first, and insert only if none does.
   - The insert uses `j: true`. A **timeout means the outcome is UNKNOWN**: abandon, back off, and make no ledger, Redis or offset step.
3. **Mark PERSISTED.** The update is conditional on `{owner, token}`; this is the fencing check.
4. **Apply to Redis.** An idempotent Lua script (ADR-0003), one call per event in one pipeline per batch (`iip_processor.redis_state`, feature 8a; keys in `docs/redis.md`). Redis unavailable or full raises a retryable error: the batch stays PERSISTED, and nothing is marked DONE, published or committed until a retry succeeds.
5. **Mark DONE** (conditional on `{owner, token}`), publish `sensor.processed`, and commit the offset.

**Fencing evaluation:**
- Fencing is enforced on the ledger, on `machine_events` (a regular collection with conditional upserts) and on Redis.
- It **cannot** be enforced on the time series insert, because storage can't check a token there.

**So correctness relies on logical deduplication:**
- The payload is a pure function of `event_id`: checksum-pinned dataset with deterministic IDs (ADR-0004) plus deterministic cleaning, with `processing_version` recorded. Every physical copy is therefore identical.
- **Canonical copy:** the lowest `token`, tie-broken by the lowest `_id`. This always selects exactly one existing copy, including the lost-acknowledgement case, where the surviving copy carries an older token.
- dbt staging and the API's raw-reading queries collapse on `event_id`. Long-range trends come from the deduplicated marts.
- `DONE` implies at least one durable copy.
- **Reconciliation** (`iip-reconcile`, feature 7c) always detects duplicate groups (read-only). Repair deletes each planned non-canonical copy by `event_id` + `token` + `_id`, so neither the canonical copy nor a copy that arrives mid-repair can match. Filtering on these non-meta fields was measured on MongoDB 8.0.40 (the spike, and the 7c live tests); rebuilding the collection from the deterministic source remains the fallback if a future server version changes this. Differing payloads are reported as conflicts, which indicate a bug, and are never repaired.

**Guarantee:** for every event that reaches `DONE` there is exactly one *logical* reading (≥ 1 physical copy, rarely 2), and counters are applied once per `event_id`.

## Consequences

- Each event costs a few extra small writes to the ledger. Throughput is measured in M2.
- Rare physical duplicates are possible, but they are deterministic, detectable and invisible to consumers.
- Testing it requires fault injection: crash after each step, lost acknowledgement, late write.

## Plain-language summary

MongoDB's time series storage is very efficient, but it can't be told "reject a second copy of this reading". So we keep a separate checklist (the ledger) recording which events we've handled, and give each attempt a numbered ticket.

If a processor freezes and comes back late, its ticket is outdated, and everywhere we *can* check tickets, its writes are refused. In the one place we can't, a late write could add a second, identical copy. Because the copies are identical, and everyone who reads the data keeps only one per event ID, nothing downstream ever sees the duplicate.

## How to explain this in an interview

> "Kafka gives at-least-once delivery, so I made processing idempotent. A ledger with leases and fencing tokens protects every write that supports conditional checks.
> The time series collection doesn't support unique indexes, transactions or conditional inserts, so there I rely on deterministic payloads plus read-side dedup with a canonical-copy rule, and I verify it with crash and lost-ack injection tests.
> I don't call it exactly-once: it's at-least-once delivery with effectively-once processing."
