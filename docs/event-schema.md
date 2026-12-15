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
| `invalid_json` | bytes are not UTF-8 JSON |
| `not_an_object` | top level is not a JSON object |
| `missing_field` | a required field is absent |
| `unexpected_field` | a field outside the six above |
| `wrong_type` | wrong JSON type; booleans are never numbers |
| `invalid_event_id` | not `mp3-` + 32 lowercase hex |
| `empty_machine_id` | blank `machine_id` |
| `invalid_timestamp` | not `YYYY-MM-DDTHH:MM:SSZ`, or not a real date-time |
| `invalid_source` | `source` is not `metropt3` |
| `invalid_event_type` | `event_type` is not `SENSOR_READING` |
| `missing_sensor` | a sensor is absent or `null` |
| `unexpected_sensor` | a sensor name outside the 15 |
| `non_finite_value` | NaN or infinity |
| `invalid_digital_value` | a digital sensor other than 0 or 1 |
| `event_id_mismatch` | well-formed `event_id` that does not match `machine_id` and `timestamp` |

Issues are ordered by field in wire order (sensors in the order listed above, then unexpected
sensors alphabetically), followed by unexpected top-level fields alphabetically.

Range checks and cleaning are not part of this contract; the processor (feature 6) owns them.

## Topics

Created by the one-shot `kafka-init` compose service
([`infra/compose/kafka/create-topics.sh`](../infra/compose/kafka/create-topics.sh)) when the
`core` profile starts. Auto-creation is disabled, so a typo never creates a topic.

| topic | partitions | retention | carries |
|---|---|---|---|
| `sensor.raw` | 3 | 7 days | `SensorEvent` wire form, from the producer |
| `sensor.processed` | 3 | 7 days | cleaned events, for the scorer (later features) |
| `sensor.anomalies` | 1 | 7 days | scored anomalies (later features) |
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
| `stage` | `producer`; the processor will add its own value (feature 6) |
| `issues` | the validation issues above, in the same order |
| `machine_id` | machine the row belongs to |
| `source_row` | the dataset's `index` value |
| `source_timestamp` | the literal source timestamp, `YYYY-MM-DD HH:MM:SS` |
| `original` | the row's sensor values in sensor order; NaN or infinity become `null` |

The record has no wall-clock fields, so the same row always produces the same bytes.
