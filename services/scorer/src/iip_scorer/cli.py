"""`iip-scorer`: score `sensor.processed` with the champion model and write each anomaly to
MongoDB `machine_events`, Kafka `sensor.anomalies` and the Redis anomaly counters
(docs/scorer.md). Run with `uv run --env-file .env iip-scorer`."""

import argparse
import logging
import os
import signal
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from types import FrameType
from typing import Final

from iip_core.logs import log_handler
from iip_processor import kafka_io as kio
from iip_processor import mongo_store as ms
from iip_processor import redis_state as rs
from iip_processor.loop import FatalError

from iip_scorer import model as md
from iip_scorer.loop import TOPIC_ANOMALIES, TOPIC_PROCESSED, Scorer
from iip_scorer.mongo_store import APP_NAME, COLLECTION, MongoAnomalies
from iip_scorer.redis_counters import CLIENT_NAME, RedisCounters

GROUP_ID: Final = "iip-scorer"
DEFAULT_BOOTSTRAP: Final = "localhost:9094"
STARTUP_TIMEOUT_S: Final = 10.0
# MLflow retries an unreachable server for about two minutes by default; startup should fail
# within seconds instead. An explicit setting in the environment wins.
MLFLOW_DEFAULTS: Final = {
    "MLFLOW_HTTP_REQUEST_MAX_RETRIES": "2",
    "MLFLOW_HTTP_REQUEST_TIMEOUT": "10",
}

log = logging.getLogger("iip_scorer")


def parse_args(
    argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None
) -> argparse.Namespace:
    env = os.environ if env is None else env
    parser = argparse.ArgumentParser(
        prog="iip-scorer",
        description=(
            "Score sensor.processed with iip_anomaly_detector@champion (resolved once at startup) "
            "and write each anomaly to MongoDB machine_events, Kafka sensor.anomalies and the "
            "Redis anomaly counters, idempotently. Ctrl+C stops cleanly. Settings: "
            "MLFLOW_TRACKING_URI, MONGO_ROOT_USERNAME / MONGO_ROOT_PASSWORD (MONGO_HOST, "
            "MONGO_PORT, MONGO_DATABASE optional), REDIS_HOST, REDIS_PORT, "
            "KAFKA_BOOTSTRAP_SERVERS; run with "
            "`uv run --env-file .env`. Exit 0: stopped cleanly, 1: startup or fatal error, "
            "2: stopped before the last batch was confirmed (the next run scores it again; an "
            "anomaly already stored may stay unpublished, see docs/scorer.md)."
        ),
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=env.get("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP),
        help="Kafka bootstrap servers (default: $KAFKA_BOOTSTRAP_SERVERS or localhost:9094)",
    )
    return parser.parse_args(argv)


def _install_stop_handlers(stop: threading.Event) -> None:
    def handle(signum: int, _frame: FrameType | None) -> None:
        log.info(
            "received %s: finishing the current batch and stopping", signal.Signals(signum).name
        )
        stop.set()

    signal.signal(signal.SIGINT, handle)
    signal.signal(signal.SIGTERM, handle)
    if hasattr(signal, "SIGBREAK"):  # Windows Ctrl+Break
        signal.signal(signal.SIGBREAK, handle)


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    env = os.environ if env is None else env
    try:
        logging.basicConfig(level=logging.INFO, handlers=[log_handler(env, "iip-scorer")])
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    args = parse_args(argv, env)
    try:
        settings = ms.settings_from_env(env)
        redis_settings = rs.settings_from_env(env)
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    for name, value in MLFLOW_DEFAULTS.items():
        os.environ.setdefault(name, value)

    producer = kio.make_producer(args.bootstrap_servers)
    try:
        kio.check_topics(
            producer, args.bootstrap_servers, (TOPIC_PROCESSED, TOPIC_ANOMALIES), STARTUP_TIMEOUT_S
        )
    except kio.StartupError as exc:
        log.error("%s", exc)
        return 1

    mongo = ms.make_client(settings, APP_NAME)
    redis = rs.make_client(redis_settings, CLIENT_NAME)
    try:
        ms.check_mongo(mongo, settings)
        rs.check_redis(redis, redis_settings)
        model = md.load_champion(env)
    except (ms.StartupError, rs.StartupError, md.StartupError) as exc:
        log.error("%s", exc)
        redis.close()
        mongo.close()
        return 1

    stop = threading.Event()
    _install_stop_handlers(stop)
    consumer = kio.make_consumer(args.bootstrap_servers, GROUP_ID)
    consumer.subscribe([TOPIC_PROCESSED])
    log.info(
        "scoring %s from %s with %s version %s into %s.%s, %s and Redis %s:%s (Ctrl+C stops "
        "cleanly)",
        TOPIC_PROCESSED,
        args.bootstrap_servers,
        model.name,
        model.version,
        settings.database,
        COLLECTION,
        TOPIC_ANOMALIES,
        redis_settings.host,
        redis_settings.port,
    )
    scorer = Scorer(
        kio.KafkaSource(consumer, kio.heartbeat_from_env(env)),
        kio.KafkaSink(producer, stop),
        MongoAnomalies(mongo[settings.database][COLLECTION]),
        RedisCounters(redis),
        model,
        stop,
        time.monotonic,
    )
    try:
        result = scorer.run()
    except FatalError as exc:
        log.error(
            "%s; stopping without committing the current batch", exc, extra={"event": "fatal"}
        )
        return 1
    finally:
        consumer.close()
        redis.close()
        mongo.close()

    stats = result.stats
    rate = stats.consumed / result.elapsed_s if result.elapsed_s > 0 else 0.0
    log.info(
        "summary: %s elapsed=%.1fs",
        stats.line(rate),
        result.elapsed_s,
        extra={
            "event": "summary",
            **asdict(stats),
            "rate": rate,
            "elapsed_s": result.elapsed_s,
            "exit_code": result.exit_code,
        },
    )
    if result.exit_code:
        log.error(
            "stopped before the last batch was confirmed; its offsets were not committed, so the "
            "next run scores it again; an anomaly already stored in MongoDB is published again "
            "only if it is flagged again (see docs/scorer.md)"
        )
    return result.exit_code
