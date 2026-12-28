# Observability

The services report what they do through their logs: one line per event, with the counters as
fields. There is no metrics server. Measured rates are in
[reports/throughput.md](reports/throughput.md).

## Log format

`IIP_LOG_FORMAT` chooses the format of every command in this repository (`iip-producer`,
`iip-processor`, `iip-scorer`, `iip-api`, `iip-reconcile`, `iip-live-state`, `iip-load-events`):

- `text` (the default, also when empty): readable lines for a terminal.
- `json`: one JSON object per line. The containers of the `app` and `replay` profiles use it.
- Anything else exits 1.

```json
{"ts": "2026-12-28T16:20:10.123Z", "level": "INFO", "service": "iip-processor",
 "logger": "iip_processor.loop", "message": "progress: consumed=5000 ...",
 "event": "progress", "consumed": 5000, "rejected": 3, "rejected_codes": {"out_of_range": 3},
 "rate": 812.4}
```

| Field | Value |
|---|---|
| `ts` | UTC time with milliseconds |
| `level`, `logger` | as in the text format |
| `service` | the command name |
| `message` | the same text as in the text format |
| `event` | only on the events below |
| `exception` | the traceback, when there is one |

Every line goes to stderr. Characters outside ASCII are escaped, so any JSON reader restores them.
The code is `packages/iip_core/src/iip_core/logs.py`. Kafka, MongoDB, Redis, MLflow, nginx and
Airflow keep their own formats.

## Events

| `event` | Service | Fields |
|---|---|---|
| `progress` | processor, scorer | every counter, and `rate`: messages per second since the previous line (about every 10 s) |
| `summary` | processor, scorer | every counter, `rate` over the whole run, `elapsed_s`, `exit_code` |
| `summary` | producer | `read`, `published`, `dlq`, `delivered`, `failed`, `unconfirmed`, `stopped`, `elapsed_s`, `resume_from` |
| `rejected` | processor | `topic`, `partition`, `offset`, `codes` |
| `rejected` | producer | `row`, `source_timestamp`, `topic`, `codes` |
| `invalid` | scorer | `topic`, `partition`, `offset`, `codes` |
| `retry` | processor, scorer | `operation`, `delay_s`; for deliveries also `failed` and `pending` |
| `fatal` | processor, scorer | the reason is in `message`; the service then exits 1 |

`codes` lists `field:code` pairs ([event-schema.md](event-schema.md)). The processor and the scorer
log at most 20 per message, then the number left out (`+24980 more`). They cut field names to 200
characters and escape control and non-ASCII characters, so one message is always one line.
Raw values and passwords are never logged.

A delivery is retried only after the Kafka client reports it as failed, up to 5 minutes into an
outage. Until then, a warning without an `event` appears every 30 seconds:
`still waiting for N Kafka delivery reports`.

## Counters

- **Processor:** `consumed`, `processed`, `rejected`, `stored`, `skipped_existing`,
  `already_done`, `applied`, `dq_logged`, `retries`, `rejected_codes`.
- **Scorer:** `consumed`, `scored`, `transition`, `missing`, `invalid`, `stale`, `anomalies`,
  `stored`, `counted`, `retries`, `invalid_codes`.

The counters belong to the process and start at zero on every start. `rejected_codes` and
`invalid_codes` count messages per issue code. A message with several issues counts once under each
different code, so their sum can be larger than `rejected` or `invalid`. These two appear only in
the JSON format.

## Reading them

PowerShell:

```powershell
# the latest counters of the processor
docker compose logs --no-log-prefix processor | ForEach-Object { $_ | ConvertFrom-Json } |
  Where-Object event -eq "progress" | Select-Object ts, consumed, rejected, retries, rate -Last 3
```

Any shell:

```bash
docker compose logs --no-log-prefix processor scorer | grep '"event": "retry"'
```

## Consumer lag

How many messages still wait for each consumer is Kafka's own number (column `LAG`):

```bash
docker compose exec kafka sh -c 'KAFKA_HEAP_OPTS=-Xmx128m /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups'
```
