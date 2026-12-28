"""`iip-processor`: validate `sensor.raw`, store valid readings in MongoDB `sensor_readings`
through the `ingest_ledger` protocol (ADR-0002), apply each to the Redis live state (ADR-0003),
publish `sensor.processed`, and mirror `sensor.dlq` into `data_quality_logs`. Run with
`uv run --env-file .env iip-processor`."""

import argparse
import logging
import os
import secrets
import signal
import socket
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from types import FrameType

from iip_core.logs import log_handler

from iip_processor.kafka_io import (
    KafkaSink,
    KafkaSource,
    StartupError,
    check_topics,
    heartbeat_from_env,
    make_consumer,
    make_producer,
)
from iip_processor.loop import TOPIC_DLQ, TOPIC_PROCESSED, TOPIC_RAW, FatalError, Processor
from iip_processor.mongo_store import (
    COLLECTION,
    LEDGER,
    READINGS,
    MongoReadings,
    MongoStore,
    check_mongo,
    make_client,
    settings_from_env,
)
from iip_processor.mongo_store import StartupError as MongoStartupError
from iip_processor.persistence import LedgerStore
from iip_processor.redis_state import RedisLiveState, check_redis
from iip_processor.redis_state import StartupError as RedisStartupError
from iip_processor.redis_state import make_client as make_redis_client
from iip_processor.redis_state import settings_from_env as redis_settings_from_env

DEFAULT_BOOTSTRAP = "localhost:9094"
STARTUP_TIMEOUT_S = 10.0

log = logging.getLogger("iip_processor")


def parse_args(
    argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None
) -> argparse.Namespace:
    env = os.environ if env is None else env
    parser = argparse.ArgumentParser(
        prog="iip-processor",
        description=(
            "Validate and clean sensor.raw, store valid readings in MongoDB sensor_readings "
            "(idempotently, through ingest_ledger), publish them to sensor.processed, reject to "
            "sensor.dlq, and record every DLQ message in data_quality_logs. Ctrl+C stops cleanly. "
            "MongoDB credentials come from MONGO_ROOT_USERNAME / MONGO_ROOT_PASSWORD "
            "(MONGO_HOST, MONGO_PORT, MONGO_DATABASE optional), Redis from REDIS_HOST / REDIS_PORT "
            "(optional); run with `uv run --env-file .env`."
        ),
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=env.get("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP),
        help="Kafka bootstrap servers (default: $KAFKA_BOOTSTRAP_SERVERS or localhost:9094)",
    )
    return parser.parse_args(argv)


def make_owner() -> str:
    """This run's ledger owner: unique per process, readable in the ledger."""
    return f"{socket.gethostname()}:{os.getpid()}:{secrets.token_hex(4)}"


def _install_stop_handlers(stop: threading.Event) -> None:
    def handle(signum: int, _frame: FrameType | None) -> None:
        log.info(
            "received %s: finishing the current batch and stopping", signal.Signals(signum).name
        )
        stop.set()

    signal.signal(signal.SIGINT, handle)
    signal.signal(signal.SIGTERM, handle)
    if hasattr(signal, "SIGBREAK"):  # Windows Ctrl+Break, also what a console can send a process
        signal.signal(signal.SIGBREAK, handle)


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    env = os.environ if env is None else env
    try:
        logging.basicConfig(level=logging.INFO, handlers=[log_handler(env, "iip-processor")])
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    args = parse_args(argv, env)
    try:
        settings = settings_from_env(env)
        redis_settings = redis_settings_from_env(env)
    except ValueError as exc:
        log.error("%s", exc)
        return 1

    producer = make_producer(args.bootstrap_servers)
    try:
        check_topics(
            producer,
            args.bootstrap_servers,
            (TOPIC_RAW, TOPIC_PROCESSED, TOPIC_DLQ),
            STARTUP_TIMEOUT_S,
        )
    except StartupError as exc:
        log.error("%s", exc)
        return 1

    client = make_client(settings)
    try:
        check_mongo(client, settings)
    except MongoStartupError as exc:
        log.error("%s", exc)
        client.close()
        return 1

    redis = make_redis_client(redis_settings)
    try:
        check_redis(redis, redis_settings)
    except RedisStartupError as exc:
        log.error("%s", exc)
        redis.close()
        client.close()
        return 1

    stop = threading.Event()
    _install_stop_handlers(stop)
    consumer = make_consumer(args.bootstrap_servers)
    consumer.subscribe([TOPIC_RAW, TOPIC_DLQ])
    database = client[settings.database]
    owner = make_owner()
    log.info(
        "consuming %s and %s from %s into %s.%s (ledger %s.%s, owner %s), Redis %s:%s, %s and "
        "%s.%s (Ctrl+C stops cleanly)",
        TOPIC_RAW,
        TOPIC_DLQ,
        args.bootstrap_servers,
        settings.database,
        READINGS,
        settings.database,
        LEDGER,
        owner,
        redis_settings.host,
        redis_settings.port,
        TOPIC_PROCESSED,
        settings.database,
        COLLECTION,
    )
    processor = Processor(
        KafkaSource(consumer, heartbeat_from_env(env)),
        KafkaSink(producer, stop),
        MongoStore(database[COLLECTION]),
        LedgerStore(
            MongoReadings(database[LEDGER], database[READINGS]), owner, RedisLiveState(redis)
        ),
        stop,
        time.monotonic,
    )
    try:
        result = processor.run()
    except FatalError as exc:
        log.error(
            "%s; stopping without committing the current batch", exc, extra={"event": "fatal"}
        )
        return 1
    finally:
        consumer.close()
        redis.close()
        client.close()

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
            "next run reprocesses it"
        )
    return result.exit_code
