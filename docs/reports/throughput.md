# Consumer throughput

How many messages per second one processor and one scorer handle when messages are waiting
(feature 27, measured on 2026-12-28).

| Consumer | Messages | Full intervals | Median msg/s | Min | Max |
|---|---|---|---|---|---|
| Processor, new readings, first run | 100,001 | 9 | **1,019** | 833 | 1,090 |
| Processor, new readings, second run | 250,000 | 21 | **1,146** | 773 | 1,239 |
| Processor, repeated readings (all already stored) | 350,000 | 15 | **2,021** | 1,479 | 2,606 |
| Scorer, new readings | 350,001 | 9 | **3,424** | 2,114 | 3,921 |

- **Compared with the need.** The compressor sends about one reading every 10 seconds, so one
  processor has about 10,000 times the capacity that real-time operation needs. Throughput only
  matters for backfills: the whole dataset (about 1.5 million readings) would take roughly 25
  minutes at the measured rate. That is a calculation, not a measured run.
- **What probably limits it.** In a single `docker stats` sample of the first run, MongoDB used about
  92 % of one CPU core and the processor
  about 43 %: each new reading costs several ledger and time series writes (ADR-0002). The scorer
  used one full core in its sample, for features and the model. It wrote 986 anomalies.
- **Not measured:** processor and scorer at the same time, several machines or partitions in
  parallel, and a database already holding the whole dataset.
- An earlier host run saw the scorer handle about 4,700 msg/s ([resources.md](resources.md), M2).
  A quarter of those messages were stale, which skips the model, and it ran on Windows, so the two
  numbers are not directly comparable.

## Method

- **Machine:** laptop, Intel Core i5-10300H (4 cores, 8 threads), 15.8 GB RAM, Windows 11, Docker
  Desktop with 7.68 GiB. The project's own MongoDB, Redis and MLflow were running but idle.
- **Isolation:** a separate compose project, `iip-bench`, with empty volumes and other host ports.
- **Load:** the first 350,000 rows of the dataset, one machine, so one Kafka partition. Kafka was
  filled first, then one consumer was started.
- **Rate:** the `rate` field of the consumer's `progress` events, one per interval of about 10
  seconds. The first interval with messages and the one in which the backlog ran out are left out.

Rates per interval:

| Run | msg/s |
|---|---|
| New, first run | 833, 909, 1090, 1045, 1088, 961, 1019, 970, 1067 |
| New, second run | 1061, 1185, 1160, 1206, 1211, 1104, 1219, 1072, 1146, 1047, 1073, 1239, 1030, 1154, 1159, 1189, 1173, 773, 889, 935, 1093 |
| Repeated | 1952, 1479, 1898, 1892, 2021, 1681, 1726, 2190, 2013, 2531, 2326, 2606, 2092, 2218, 2498 |
| Scorer | 2114, 3337, 3281, 3227, 3758, 3560, 3424, 3747, 3921 |

## Commands

Run in Bash (Git Bash on Windows) from the repository root, with the `ml` profile up and a trained
champion:

```bash
export MSYS_NO_PATHCONV=1 KAFKA_HOST_PORT=19094 MONGO_PORT=27117 REDIS_PORT=16379
bench="docker compose -p iip-bench --profile core --profile app --profile replay"
$bench up -d kafka-init mongo-init redis

# new readings (a second producer run published one more row, hence 100,001)
$bench run --rm -T producer --speed max --limit 100000
$bench up -d --no-deps processor             # until consumed reaches the number published
$bench stop processor
$bench run --rm -T producer --speed max --start "2020-02-14 13:46:16" --limit 250000
$bench up -d --no-deps --force-recreate processor
$bench stop processor

# scorer: it reads the champion through a forwarder, so it never sees the other project's stores
echo 'server { listen 5000; location / { proxy_pass http://iip-mlflow-1:5000; proxy_set_header Host mlflow:5000; proxy_buffering off; } }' > /path/to/forward.conf
docker create --name iip-bench-forward --network iip_default -v /path/to/forward.conf:/etc/nginx/conf.d/default.conf:ro iip-frontend
docker network connect --alias mlflow iip-bench_default iip-bench-forward
docker start iip-bench-forward
$bench up -d --no-deps scorer
$bench stop scorer

# repeated readings
$bench run --rm -T producer --speed max --limit 350000
$bench up -d --no-deps --force-recreate processor

# the rates of the last consumer started
$bench logs --no-log-prefix processor | grep '"event": "progress"'

# remove everything; `-p iip-bench` keeps this away from the real data
docker rm -f iip-bench-forward
$bench down -v
```
