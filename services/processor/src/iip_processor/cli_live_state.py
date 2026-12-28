"""`iip-live-state`: compare the Redis live state with MongoDB, or rebuild it (ADR-0003).

Read-only by default. `--rebuild` needs the processor and the scorer stopped. Run with
`uv run --env-file .env iip-live-state`. Exit 0 when Redis matches MongoDB, 1 on an error or a
refused rebuild, 3 on drift.
"""

import argparse
import logging
import os
from collections.abc import Mapping, Sequence
from typing import Final

from iip_core.logs import log_handler
from pymongo.errors import PyMongoError
from redis.exceptions import RedisError

from iip_processor import live_state as ls
from iip_processor import mongo_store as ms
from iip_processor import redis_state as rs
from iip_processor.loop import FatalError, TransientError

EXIT_DRIFT: Final = 3

log = logging.getLogger("iip_live_state")


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="iip-live-state",
        description=(
            "Compare the Redis live state, reading and anomaly counters included, with MongoDB "
            "(read-only; safe while the processor and the scorer run). With --rebuild, and "
            "iip-processor and iip-scorer stopped, recompute it from MongoDB and switch to it "
            "atomically. Exit 0: match, 1: error or refused rebuild, 3: drift. "
            "Settings come from MONGO_* and REDIS_PORT; run with `uv run --env-file .env`."
        ),
    )
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="rebuild from MongoDB (stop iip-processor and iip-scorer first)",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    env = os.environ if env is None else env
    try:
        logging.basicConfig(level=logging.INFO, handlers=[log_handler(env, "iip-live-state")])
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    args = parse_args(argv)
    try:
        settings = ms.settings_from_env(env)
        redis_settings = rs.settings_from_env(env)
    except ValueError as exc:
        log.error("%s", exc)
        return 1

    mongo = ms.make_client(settings)
    redis = rs.make_client(redis_settings, ls.CLIENT_NAME)
    previous = None
    try:
        ms.check_mongo(mongo, settings)
        rs.check_redis(redis, redis_settings)
        database = mongo[settings.database]

        def load() -> ls.Expected:
            return ls.read_expected(
                database[ms.LEDGER], database[ms.READINGS], database[ls.MACHINE_EVENTS]
            )

        if args.rebuild:
            previous = ls.rebuild(redis, redis_settings.db, load)
            log.info("rebuilt: version %d -> %d", previous.version, previous.version + 1)
        report = ls.check(redis, load)
    except (ms.StartupError, rs.StartupError, FatalError, TransientError) as exc:
        log.error("%s", exc)
        return 1
    except PyMongoError as exc:
        log.error("%s", ms.classify(exc, "reading MongoDB"))
        return 1
    except RedisError as exc:
        log.error("%s", rs.classify(exc, "reading Redis"))
        return 1
    finally:
        redis.close()
        mongo.close()

    summary = (
        f"database={settings.database} version={report.redis.version} "
        f"redis_total={ls.total_of(report.redis)} done={report.expected.done} "
        f"not_done={len(report.expected.not_done)} machines={len(report.expected.newest_ms)} "
        f"drift={len(report.drift)}"
    )
    if previous is not None:
        summary += f" previous_version={previous.version} previous_total={ls.total_of(previous)}"
    summary += (
        f" redis_anomalies={ls.count_of(report.redis.anomaly_total)} "
        f"anomalies={report.expected.anomaly_total}"
    )
    log.info("summary: %s", summary)
    for problem in report.drift:
        log.warning("drift: %s", problem)
    return EXIT_DRIFT if report.drift else 0
