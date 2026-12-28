# The concepts behind the platform

Each section explains one idea in plain words, then says where this project uses it.

## Kafka

Kafka is a durable log of messages. A **topic** is a named log, such as `sensor.raw`. Each topic is
split into **partitions**, and order is guaranteed only within a partition. Messages with the same key
go to the same partition, so keying by `machine_id` keeps one machine's readings in order.

A **consumer group** shares the partitions of a topic between its members. Each group remembers its
position in every partition, its **offset**. Reading does not remove a message, so the processor and
the scorer read at their own pace, and a replay is possible. When a member joins or leaves, Kafka
hands out the partitions again: a **rebalance**. A message in flight at that moment can be delivered
twice.

A **dead letter queue** (DLQ) is a topic for messages that cannot be processed. A bad reading goes to
`sensor.dlq` with its reasons, and the rest of the stream continues.

**Here:** [topics](../event-schema.md#topics), [throughput](../reports/throughput.md).

## Delivery guarantees and idempotency

A consumer that crashes after its work but before it saves its offset will see the same message
again. That is **at-least-once** delivery: nothing is lost, but repeats happen.

An operation is **idempotent** when doing it twice has the same result as doing it once. The platform
accepts repeats and makes every write idempotent. The key is a fixed `event_id` computed from the
machine and the timestamp, so a repeated reading is recognised. The effect is that each reading counts
once, although it may be delivered several times.

**Here:** [ADR-0002](../adr/0002-idempotent-timeseries-persistence.md),
[ADR-0004](../adr/0004-event-identity.md),
[delivery guarantee](../event-schema.md#processor-delivery-guarantee).

## Leases and fencing tokens

A **lease** is a lock that expires. A processor claims a reading for 60 seconds; if it dies, another
one can take over later.

A lease alone is not enough. A processor can freeze, lose its lease, wake up and continue as if
nothing had happened. A **fencing token** solves this: every claim gets a higher number, and a write
with an old number is refused.

**Here:** the `ingest_ledger` collection ([MongoDB](../mongodb.md#ingest_ledger-regular-collection)).

## MongoDB time series collections

A **time series collection** is built for "a measurement at a time". MongoDB groups neighbouring
measurements of one source into **buckets** and stores them compressed, which saves space and makes
time ranges fast to read. An **index** then finds one machine's newest readings without a full scan.

The price is fewer guarantees: no unique index and no validator. That is why the ledger above exists,
and why every reader keeps one copy per `event_id`.

**Here:** [sensor_readings](../mongodb.md#sensor_readings-time-series-source-of-truth).

## Redis atomicity and Lua scripts

"Has this reading been counted? If not, add one" is two steps. If another program acts between them,
or the first one crashes, the counter is wrong. Redis runs a **Lua script** as one uninterrupted step,
so the check, the counter, the latest reading and the live message happen together.

**Here:** [the apply script](../redis.md#apply-script),
[ADR-0003](../adr/0003-redis-derived-state.md).

## Event time and processing time

**Event time** is when something happened; **processing time** is when the system saw it. In a replay
they are years apart: a reading from June 2020 can arrive today.

Everything about the machine uses event time: history, windows, daily charts and anomalies. Only the
`online` heartbeat and "last update" use processing time, because they describe the system. An older
reading that arrives late is stored, but never replaces a newer "latest reading".

**Here:** [Redis keys](../redis.md#keys), [gaps and order](../features.md#gaps-and-order).

## SSE and WebSocket

Both keep a connection open so the server can send updates. A **WebSocket** works in both directions.
**Server-Sent Events** (SSE) work in one direction over plain HTTP, and the browser reconnects by
itself.

The dashboard only listens, so SSE is enough. Messages missed during a disconnect are not sent
again; the page reloads the current state when it reconnects.

**Here:** [`GET /api/stream`](../api.md#get-apistream).

## ELT, data layers and Parquet

**ETL** transforms data before loading it. **ELT** loads a faithful copy first and transforms it
inside the analytics database. The raw copy stays available, so a transformation can be corrected and
run again without touching the source.

The data passes through **layers**: raw (an exact copy), staging (cleaned, one row per reading),
intermediate (calculations) and marts (tables ready to use). **Parquet** is the file format between
the steps. It stores data by column, with types and compression, so reading three columns of a large
table is quick.

**Here:** [ELT pipeline](../pipeline.md).

## DuckDB's single writer

**DuckDB** is an analytics database that lives in one file and needs no server. Only one process at a
time can open that file for writing.

The project makes this a rule: dbt is the only writer. The API never opens the database; it reads the
Parquet files that dbt exports.

**Here:** [ADR-0001](../adr/0001-architecture-overview.md), [marts](../pipeline.md#marts).

## dbt models and tests

A dbt **model** is a SQL query saved in a file. dbt works out the order from the references between
the models and builds them. A dbt **test** is a query that looks for rows that should not exist, such
as a missing key or an impossible temperature. When a test fails, the models that depend on it are not
built, so bad data does not reach the dashboard.

**Here:** [dbt models](../pipeline.md#dbt-models),
[data quality tests](../pipeline.md#data-quality-tests).

## Airflow DAGs, tasks and retries

A **DAG** is a set of **tasks** with an order and no loops. Airflow runs it on a schedule, keeps the
log of each task and shows what failed. A **retry** helps with problems that go away, such as a
database that is starting. It does not help with bad data, so the quality gate has no retries: it
fails the run at once.

Airflow also has **pools**, which limit how many tasks use a shared resource. This project does not
need one: it has one DAG and allows one run at a time.

**Here:** [the DAG `iip_elt`](../pipeline.md#the-dag-iip_elt).

## Features and temporal leakage

A model does not see raw readings only. It gets **features**: values calculated from them, such as the
average pressure of the last five minutes.

**Leakage** means that information from the future reaches the model during training. The results then
look good and fail in real use. Three rules prevent it here: windows look only backwards, training uses
only the period before the first failure, and limits are calculated from the training period alone.
Training and the live scorer use the same feature code, so they cannot drift apart.

**Here:** [model input features](../features.md),
[leakage risks](../reports/eda-report.md#leakage-risks-and-the-constraints-they-set).

## Isolation Forest and the baseline

There are too few failures to learn from examples, so the detectors learn what is normal.

- The **baseline** measures how far a value is from its usual level. It is simple, and a more complex
  model has to beat it.
- **Isolation Forest** splits the data at random again and again. An unusual reading is separated from
  the rest after few splits, which gives it a high score.
- **Local Outlier Factor** (LOF) compares how crowded a reading's neighbourhood is with that of its
  neighbours.

The baseline touched 2 of the 4 failure windows. The other two detectors touched all 4, but LOF raised
about ten times as many false alarms as Isolation Forest, which therefore became the champion.

**Here:** [model evaluation](../reports/model-evaluation.md), [limitations](../limitations.md#the-models).

## MLflow tracking and the model registry

**Tracking** records each training run: its settings, results and files. The **registry** gives every
trained model a version number. An **alias** is a movable label on one version.

The scorer asks for the version labelled `champion`, so a new model goes live by moving the label and
restarting the scorer. Each anomaly stores the version that found it.

**Here:** [MLflow](../mlflow.md#anomaly-models-and-the-champion).
