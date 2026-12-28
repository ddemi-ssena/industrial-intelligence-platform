"""`iip-producer`: replay the pinned MetroPT-3 dataset into Kafka.

Examples (from the repo root, with `docker compose --profile core up -d` running):
    uv run iip-producer --speed max --limit 1000
    uv run iip-producer --speed 60 --start "2020-06-05 08:00:00"
    uv run iip-producer --interval 0.5
"""

import argparse
import logging
import os
import signal
import threading
import time
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from types import FrameType

from iip_core.logs import log_handler
from iip_dataset.load import load_parquet
from iip_dataset.prepare import PARQUET_NAME

from iip_producer.kafka_sink import (
    STARTUP_TIMEOUT_S,
    KafkaSink,
    StartupError,
    check_topics,
    make_producer,
)
from iip_producer.replay import TOPIC_DLQ, TOPIC_RAW, Pacer, iter_rows, replay, select_rows

log = logging.getLogger("iip_producer")

DEFAULT_PARQUET = Path("data") / "raw" / PARQUET_NAME
DEFAULT_BOOTSTRAP = "localhost:9094"
_LITERAL_FORMAT = "%Y-%m-%d %H:%M:%S"


def _speed(text: str) -> float | None:
    if text == "max":
        return None
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"must be a number or 'max', got {text!r}") from None
    if not value > 0:
        raise argparse.ArgumentTypeError(f"must be greater than 0, got {text!r}")
    return value


def _positive_float(text: str) -> float:
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"must be a number, got {text!r}") from None
    if not value > 0:
        raise argparse.ArgumentTypeError(f"must be greater than 0, got {text!r}")
    return value


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"must be an integer, got {text!r}") from None
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {text!r}")
    return value


def _literal(text: str) -> str:
    try:
        parsed = datetime.strptime(text, _LITERAL_FORMAT)
    except ValueError:
        raise argparse.ArgumentTypeError(f"must be 'YYYY-MM-DD HH:MM:SS', got {text!r}") from None
    if parsed.strftime(_LITERAL_FORMAT) != text:
        raise argparse.ArgumentTypeError(f"must be 'YYYY-MM-DD HH:MM:SS', got {text!r}")
    return text


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="iip-producer", description="Replay MetroPT-3 readings into Kafka in time order."
    )
    pacing = parser.add_mutually_exclusive_group()
    pacing.add_argument(
        "--speed",
        type=_speed,
        default=1.0,
        help="source-time factor: 1 = real time (default), 60 = one source minute per second, "
        "'max' = no waiting. Dataset gaps are scaled, not skipped.",
    )
    pacing.add_argument(
        "--interval", type=_positive_float, help="fixed seconds between messages instead"
    )
    parser.add_argument("--start", type=_literal, help="first source timestamp (inclusive)")
    parser.add_argument("--end", type=_literal, help="last source timestamp (inclusive)")
    parser.add_argument("--limit", type=_positive_int, help="stop after this many rows")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP),
        help="Kafka bootstrap servers (default: $KAFKA_BOOTSTRAP_SERVERS or localhost:9094)",
    )
    parser.add_argument("--parquet", type=Path, default=DEFAULT_PARQUET, help="dataset Parquet")
    return parser.parse_args(argv)


def pacer_from_args(args: argparse.Namespace) -> Pacer:
    if args.interval is not None:
        return Pacer(speed=None, interval=args.interval)
    speed: float | None = args.speed
    return Pacer(speed=speed)


def _install_stop_handlers(stop: threading.Event) -> None:
    def handle(signum: int, _frame: FrameType | None) -> None:
        log.info("received %s: finishing queued messages and stopping", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGINT, handle)
    signal.signal(signal.SIGTERM, handle)
    if hasattr(signal, "SIGBREAK"):  # Windows Ctrl+Break, also what a console can send a process
        signal.signal(signal.SIGBREAK, handle)


def main(argv: Sequence[str] | None = None) -> int:
    try:
        logging.basicConfig(level=logging.INFO, handlers=[log_handler(os.environ, "iip-producer")])
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    args = parse_args(argv)
    if args.start and args.end and args.start > args.end:
        log.error("--start %s is after --end %s", args.start, args.end)
        return 1
    if not args.parquet.exists():
        log.error(
            "%s not found; run `uv run python scripts/download_dataset.py` first", args.parquet
        )
        return 1

    producer = make_producer(args.bootstrap_servers)
    try:
        check_topics(producer, args.bootstrap_servers, (TOPIC_RAW, TOPIC_DLQ), STARTUP_TIMEOUT_S)
    except StartupError as exc:
        log.error("%s", exc)
        return 1

    rows = select_rows(load_parquet(args.parquet), args.start, args.end, args.limit)
    pacer = pacer_from_args(args)
    log.info(
        "replaying %d rows to %s at %s (Ctrl+C stops cleanly)",
        len(rows),
        args.bootstrap_servers,
        pacer.describe(),
    )

    stop = threading.Event()
    _install_stop_handlers(stop)
    result = replay(
        iter_rows(rows), KafkaSink(producer, stop), pacer, clock=time.monotonic, stop=stop
    )

    log.info(
        "summary: read=%d published=%d dlq=%d delivered=%d failed=%d unconfirmed=%d "
        "stopped=%s elapsed=%.1fs resume_from=%s",
        result.rows_read,
        result.published,
        result.dlq,
        result.delivered,
        result.failed,
        result.unconfirmed,
        result.stopped,
        result.elapsed_s,
        result.resume_from or "-",
        extra={
            "event": "summary",
            "read": result.rows_read,
            "published": result.published,
            "dlq": result.dlq,
            "delivered": result.delivered,
            "failed": result.failed,
            "unconfirmed": result.unconfirmed,
            "stopped": result.stopped,
            "elapsed_s": result.elapsed_s,
            "resume_from": result.resume_from,
        },
    )
    if result.exit_code:
        log.error(
            "some messages were not confirmed; rerun with --start %r to continue",
            result.resume_from,
        )
    elif result.resume_from:
        log.info("to continue, rerun with --start %r", result.resume_from)
    return result.exit_code
