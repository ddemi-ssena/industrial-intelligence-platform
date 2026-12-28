# SensorEvent schema

The message every service exchanges for one sensor reading, on Kafka `sensor.raw` and
`sensor.processed`. The code is `packages/iip_core/src/iip_core/events.py`; identity is decided in
[ADR-0004](adr/0004-event-identity.md).

## Wire form

UTF-8 JSON, compact separators, keys in this order. The same event always encodes to the same
bytes.

```json
{
  "event_id": "mp3-81c3a74e278a3c000a0e70a7bb43b35d",
  "machine_id": "METROPT_COMPRESSOR_01",
  "timestamp": "2020-02-01T00:00:00Z",
  "sensor_data": {
    "TP2": -0.0120000000000004, "TP3": 9.358, "H1": 9.34, "DV_pressure": -0.0240000000000009,
    "Reservoirs": 9.358, "Oil_temperature": 53.60000000000001, "Motor_current": 0.04,
    "COMP": 1.0, "DV_eletric": 0.0, "Towers": 1.0, "MPG": 1.0, "LPS": 0.0,
    "Pressure_switch": 1.0, "Oil_level": 1.0, "Caudal_impulses": 1.0
  },
  "source": "metropt3",
  "event_type": "SENSOR_READING"
}
```

The first row of the pinned file, indented here for reading; on the wire it is one line with no
spaces. Values are the source floats exactly as stored, not rounded.

| field | type | rule |
|---|---|---|
| `event_id` | string | `mp3-` + 32 lowercase hex; equals `event_id(machine_id, source timestamp)` |
| `machine_id` | string | not blank; `METROPT_COMPRESSOR_01` for the real compressor |
| `timestamp` | string | `YYYY-MM-DDTHH:MM:SSZ`; the original reading time, read as UTC |
| `sensor_data` | object | exactly the 15 sensors below; finite numbers |
| `source` | string | `metropt3` |
| `event_type` | string | `SENSOR_READING` |

- Analog sensors (number): `TP2`, `TP3`, `H1`, `DV_pressure`, `Reservoirs`, `Oil_temperature`,
  `Motor_current`. Units are in [`data-quality-report.md`](reports/data-quality-report.md).
  Slightly negative pressures are normal and valid.
- Digital sensors (number, `0` or `1`): `COMP`, `DV_eletric`, `Towers`, `MPG`, `LPS`,
  `Pressure_switch`, `Oil_level`, `Caudal_impulses`.
- The source timestamp `2020-02-01 00:00:00` and the wire timestamp `2020-02-01T00:00:00Z` map
  one to one.
- The field set is closed: unknown fields and unknown sensors are rejected.

## Validation

`decode_event(raw)` and `validate_event(payload)` return either an event or every issue found,
never both, and never raise on bad input. An issue is a `field` path (`sensor_data.TP2`, or empty
for the whole payload) and a `code`. Issues never include raw values, so they are safe to log and
to put on the DLQ.

| code | meaning |
|---|---|
| `invalid_json` | bytes are not UTF-8 JSON, or they hold an integer with too many digits to read (over 4,300) |
| `not_an_object` | top level is not a JSON object |
| `missing_field` | a required field is absent |
| `unexpected_field` | a field outside the six above |
| `wrong_type` | wrong JSON type; booleans are never numbers |
| `invalid_event_id` | not `mp3-` + 32 lowercase hex |
| `empty_machine_id` | blank `machine_id` |
| `invalid_machine_id` | `machine_id` longer than 128 characters, or not encodable as UTF-8 (a lone surrogate such as `\ud800`) |
| `invalid_timestamp` | not `YYYY-MM-DDTHH:MM:SSZ`, or not a real date-time |
| `invalid_source` | `source` is not `metropt3` |
| `invalid_event_type` | `event_type` is not `SENSOR_READING` |
| `missing_sensor` | a sensor is absent or `null` |
| `unexpected_sensor` | a sensor name outside the 15 |
| `non_finite_value` | NaN, infinity, or a number too large for a 64-bit float |
| `invalid_digital_value` | a digital sensor other than 0 or 1 |
| `event_id_mismatch` | well-formed `event_id` that does not match `machine_id` and `timestamp` |

Issues are ordered by field in wire order (sensors in the order listed above, then unexpected
sensors alphabetically), followed by unexpected top-level fields alphabetically.

Range checks and cleaning are not part of this contract; the processor adds them (see
[Processed event](#processed-event)).

## Topics

Created by the one-shot `kafka-init` compose service
([`infra/compose/kafka/create-topics.sh`](../infra/compose/kafka/create-topics.sh)) when the
`core` profile starts. Auto-creation is disabled, so a typo never creates a topic.

| topic | partitions | retention | carries |
|---|---|---|---|
| `sensor.raw` | 3 | 7 days | `SensorEvent` wire form, from the producer |
| `sensor.processed` | 3 | 7 days | processed events, from the processor, for the scorer |
| `sensor.anomalies` | 1 | 7 days | anomalies flagged by the scorer ([anomaly message](#anomaly-message)) |
| `sensor.dlq` | 1 | 7 days | rejected rows and messages with their issue codes |

All topics have replication factor 1 (single broker) and `cleanup.policy=delete`. Messages are
keyed by `machine_id`, so one machine's readings stay in one partition and in order. Do not
change a partition count without draining the topic first
([ADR-0002](adr/0002-idempotent-timeseries-persistence.md)).

## Producer-stage DLQ record

When the producer cannot turn a source row into a valid event, it publishes this record to
`sensor.dlq` instead and carries on. Key: `machine_id`. Value: compact UTF-8 JSON, keys in this
order:

```json
{"stage":"producer","issues":[{"field":"sensor_data.LPS","code":"invalid_digital_value"}],
 "machine_id":"METROPT_COMPRESSOR_01","source_row":123,"source_timestamp":"2020-02-01 00:00:10",
 "original":{"TP2":1.5,"...":"...","LPS":0.5}}
```

| field | meaning |
|---|---|
| `stage` | `producer` |
| `issues` | the validation issues above, in the same order |
| `machine_id` | machine the row belongs to |
| `source_row` | the dataset's `index` value |
| `source_timestamp` | the literal source timestamp, `YYYY-MM-DD HH:MM:SS` |
| `original` | the row's sensor values in sensor order; NaN or infinity become `null` |

The record has no wall-clock fields, so the same row always produces the same bytes.

## Processed event

For every `sensor.raw` message that passes, the processor (`uv run --env-file .env
iip-processor`) publishes the cleaned event to `sensor.processed`. Code:
`packages/iip_core/src/iip_core/processing.py`. Key: `machine_id`. Value: compact UTF-8 JSON, the
`SensorEvent` keys in the same order plus `processing_version`:

```json
{"event_id":"mp3-81c3a74e278a3c000a0e70a7bb43b35d","machine_id":"METROPT_COMPRESSOR_01",
 "timestamp":"2020-02-01T00:00:00Z","sensor_data":{"TP2":-0.0120000000000004,"TP3":9.358,
 "H1":9.34,"DV_pressure":-0.0240000000000009,"Reservoirs":9.358,"Oil_temperature":53.60000000000001,
 "Motor_current":0.04,"COMP":1,"DV_eletric":0,"Towers":1,"MPG":1,"LPS":0,"Pressure_switch":1,
 "Oil_level":1,"Caudal_impulses":1},"source":"metropt3","event_type":"SENSOR_READING",
 "processing_version":"1"}
```

- Analog values are passed through unchanged; digital values become the integers `0` and `1`.
- The same input always produces the same bytes, so a redelivered message yields an identical copy.
- The scorer checks each `sensor.processed` value again with the same rules and issue codes, plus
  `missing_value` for a message without a value.
- On top of the validation above, the processor applies two more checks:

| code | field | meaning |
|---|---|---|
| `out_of_range` | `sensor_data.<name>` | analog value outside its physical bounds (below) |
| `key_mismatch` | `key` | the Kafka key is missing or differs from `machine_id` |

Bounds are inclusive and reject only physically impossible values; every reading in the pinned
file is inside them, and slightly negative pressures (a near-zero sensor offset) are kept.

| sensors | bounds |
|---|---|
| `TP2`, `TP3`, `H1`, `DV_pressure`, `Reservoirs` | -1 to 20 bar |
| `Oil_temperature` | -40 to 150 °C |
| `Motor_current` | -1 to 50 A |

Range checks run only on an otherwise valid event. `key_mismatch` is checked whenever the payload
has a usable `machine_id` and comes after all field issues.

## Processor-stage DLQ record

A rejected `sensor.raw` message goes to `sensor.dlq` as this record. Key: the parsed
`machine_id`, else the original key when it is at most 1,024 bytes, else none. Value: compact
UTF-8 JSON, keys in this order:

```json
{"stage":"processor","issues":[{"field":"sensor_data.TP2","code":"out_of_range"}],
 "event_id":"mp3-81c3a74e278a3c000a0e70a7bb43b35d","machine_id":"METROPT_COMPRESSOR_01",
 "timestamp":"2020-02-01T00:00:00Z","source_topic":"sensor.raw","source_partition":1,
 "source_offset":42,"key":"METROPT_COMPRESSOR_01","original_text":"{...}"}
```

| field | meaning |
|---|---|
| `stage` | `processor` |
| `issues` | the first 100 issues, in the order above; each `field` is cut to 200 characters |
| `issues_total` | present only when there are more than 100 issues: the full count |
| `event_id`, `machine_id`, `timestamp` | the message's own values when well-formed, else `null` |
| `source_topic`, `source_partition`, `source_offset` | where the rejected message was read |
| `key` | the original key as text (its first 1,024 bytes), or `null` when absent or not UTF-8 |
| `key_size` | present only when the key is longer than 1,024 bytes: its full length in bytes |
| `original_text` / `original_base64` | the original value: text when it is UTF-8, else base64 (exactly one is present) |
| `original_truncated`, `original_size` | present only when the value is longer than 65,536 bytes: `true`, and the full value's length in bytes |

No wall-clock fields: reprocessing the same message produces the same bytes.

**Size bound.** At most the first 65,536 bytes of the value are embedded
(`MAX_ORIGINAL_BYTES` in `iip_core.processing`). Together with the limits on issues, field names,
keys and `machine_id`, this keeps the record and its key below Kafka's 1,000,000-byte client limit
even when every character needs JSON escaping. A lone surrogate in a field name becomes `?`.
Whether the value is kept as text or base64 is decided on the full value. A text prefix that ends
inside a multi-byte character drops that partial character, and a cut key does the same. A message within every limit is embedded
whole, with no extra fields. If Kafka still refuses an output message, the processor stops with
exit code 1 and the error; the offset stays uncommitted.

## data_quality_logs (MongoDB)

The processor also consumes `sensor.dlq` and stores one document per distinct DLQ record, from
either stage, in the `data_quality_logs` collection of `MONGO_DATABASE` (validator and indexes:
[docs/mongodb.md](mongodb.md)):

| field | meaning |
|---|---|
| `_id` | `"dq-"` + the first 32 hex characters of SHA-256 over the DLQ value bytes |
| `stage` | `producer`, `processor`, or `unknown` for a record of neither shape |
| `reason` | the issue codes joined with `,`; `unparseable_dlq_record` for `unknown` |
| `issues` | the issue list (`[]` for `unknown`) |
| `event_id` | processor records: their `event_id`; producer records: derived from `machine_id` and `source_timestamp` (ADR-0004); `null` when not well-formed |
| `machine_id` | the machine, or `null` |
| `timestamp` | the reading's time as a UTC date, or `null` |
| `dlq` | `{partition, offset}` of the DLQ message the document came from |
| `record` / `record_text` | the parsed DLQ record, or its text when it cannot be stored as a document (exactly one is present). Not storable: a field name with a `$` prefix, `.` or NUL, a lone surrogate, an integer beyond 64 bits, or more than 50 levels of nesting |
| `logged_at` | when the document was first written (UTC) |

Writes are upserts with `$setOnInsert`, so a redelivered DLQ message neither duplicates nor
changes its document.

## Anomaly message

The online scorer ([scorer.md](scorer.md)) publishes one `sensor.anomalies` message per flagged
reading, built by `iip_core.anomalies.anomaly_message`. Key: `machine_id` (UTF-8). Value:
compact UTF-8 JSON, the same bytes for the same anomaly:

```json
{"anomaly_id":"anomaly:mp3-...","event_id":"mp3-...","machine_id":"METROPT_COMPRESSOR_01",
 "timestamp":"2020-06-05T10:05:12Z","score":0.7123,"model_name":"iip_anomaly_detector",
 "model_version":"1","sensor_data":{"TP2":8.1,"...":0.0,"COMP":0,"...":1}}
```

| field | notes |
|---|---|
| `anomaly_id` | `anomaly:<event_id>`, also the `machine_events` `_id`; deduplicate on it |
| `event_id`, `machine_id`, `timestamp` | the scored reading's, `timestamp` in the wire form |
| `score` | finite float, higher is more anomalous; not comparable across model versions |
| `model_name`, `model_version` | the registered model and the version that flagged it (strings) |
| `sensor_data` | the reading's 15 sensors: analogs as floats, digitals as `0`/`1` |

A retried or rescored batch can publish the same `anomaly_id` again, so consumers deduplicate on
it. Delivery is not guaranteed: an anomaly stored just before the scorer stopped is published again
only if the restarted scorer flags it again, which a reading in its 300 s warm-up never is
([scorer.md](scorer.md#writes-and-idempotency)).
MongoDB `machine_events` holds exactly one record per anomaly and is the source of truth.

## Processor delivery guarantee

At-least-once delivery with effectively-once storage ([ADR-0002](adr/0002-idempotent-timeseries-persistence.md)).
For each batch the processor:

1. stores every valid reading in `sensor_readings` through the `ingest_ledger` protocol
   (claim, insert with `j: true`, PERSISTED, DONE; see [mongodb.md](mongodb.md));
2. publishes `sensor.processed` and `sensor.dlq` and waits until Kafka acknowledges every message;
3. writes the `data_quality_logs` entries;
4. commits the offsets.

Connection failures and timeouts are retried with backoff (0.5 s doubling to 30 s); a timed-out
write counts as outcome unknown, so the batch is retried from step 1. A crash or a retry can
therefore repeat any step. Repeats are harmless: an event already DONE is not written again, a
takeover inserts only when no copy exists, and outputs are identical and deduplicated
downstream by `event_id`.
