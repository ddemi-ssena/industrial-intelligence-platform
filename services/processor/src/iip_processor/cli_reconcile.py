"""`iip-reconcile`: check `sensor_readings` against ADR-0002 and optionally repair duplicates.

Read-only by default. `--repair` deletes the non-canonical copies of identical duplicate groups
(lowest token, then lowest `_id`, is kept). Run with `uv run --env-file .env iip-reconcile`.
Exit 0 when clean, 1 on an error, 3 when a conflict group or a DONE entry without a copy needs
a human.
"""

import argparse
import logging
import os
from collections.abc import Mapping, Sequence
from typing import Final

from iip_core.logs import log_handler
from pymongo.errors import PyMongoError

from iip_processor import reconcile as rc
from iip_processor.loop import FatalError, TransientError
from iip_processor.mongo_store import (
    LEDGER,
    READINGS,
    StartupError,
    check_mongo,
    make_client,
    settings_from_env,
)

EXAMPLES: Final = 20
EXIT_ATTENTION: Final = 3

log = logging.getLogger("iip_reconcile")


def positive(text: str) -> int:
    if not text.isdigit() or int(text) < 1:
        raise argparse.ArgumentTypeError(f"must be a positive integer, got {text!r}")
    return int(text)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="iip-reconcile",
        description=(
            "Find duplicate copies in MongoDB sensor_readings and DONE ledger entries without a "
            "copy (read-only). With --repair, delete the non-canonical copies of identical "
            "groups; conflicting groups are never touched. Credentials come from "
            "MONGO_ROOT_USERNAME / MONGO_ROOT_PASSWORD; run with `uv run --env-file .env`."
        ),
    )
    parser.add_argument("--repair", action="store_true", help="delete non-canonical copies")
    parser.add_argument(
        "--limit-groups",
        type=positive,
        default=None,
        metavar="N",
        help="repair at most N identical groups in this run (default: all)",
    )
    return parser.parse_args(argv)


def exit_code(conflicts: int, done_without_copy: int) -> int:
    return EXIT_ATTENTION if conflicts or done_without_copy else 0


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    env = os.environ if env is None else env
    try:
        logging.basicConfig(level=logging.INFO, handlers=[log_handler(env, "iip-reconcile")])
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    args = parse_args(argv)
    try:
        settings = settings_from_env(env)
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    client = make_client(settings)
    try:
        check_mongo(client, settings)
        database = client[settings.database]
        readings, ledger = database[READINGS], database[LEDGER]
        sums = rc.totals(readings)
        groups = rc.find_groups(readings)
        missing = rc.done_without_copy(ledger, readings)
        identical = [g for g in groups if g.kind == rc.IDENTICAL]
        conflicts = len(groups) - len(identical)
        summary = (
            f"database={settings.database} readings={sums.readings} "
            f"distinct_event_ids={sums.distinct_event_ids} duplicate_groups={len(groups)} "
            f"identical={len(identical)} conflict={conflicts} "
            f"extra_copies={sum(len(g.copies) - 1 for g in groups)} done_without_copy={missing}"
        )
        if args.repair:
            chosen = identical[: args.limit_groups] if args.limit_groups else identical
            result = rc.repair(readings, chosen)
            summary += (
                f" repaired_groups={len(chosen)} deleted={result.deleted} "
                f"verified_groups={result.verified_groups} "
                f"unverified_groups={result.unverified_groups}"
            )
    except StartupError as exc:
        log.error("%s", exc)
        return 1
    except (FatalError, TransientError) as exc:
        log.error("%s", exc)
        return 1
    except PyMongoError as exc:  # anything the helpers did not classify
        log.error("MongoDB error (%s)", type(exc).__name__)
        return 1
    finally:
        client.close()

    log.info("summary: %s", summary)
    for group in groups[:EXAMPLES]:
        log.info("group: event_id=%s kind=%s tokens=%s", group.event_id, group.kind, group.tokens)
    if len(groups) > EXAMPLES:
        log.info("... %d more groups", len(groups) - EXAMPLES)
    code = exit_code(conflicts, missing)
    if code:
        log.warning("conflict groups or DONE entries without a copy need a human (exit %d)", code)
    return code
