"""`iip-api`: serve the API on 127.0.0.1 (docs/api.md).

Run with `uv run --env-file .env iip-api [--port N]`. The API starts even when Redis or MongoDB
is down; `/api/health` then reports `degraded`. Exit 1 on invalid settings.
"""

import argparse
import logging
import os
from collections.abc import Mapping, Sequence
from typing import Final

import uvicorn

from iip_api import settings as st
from iip_api.app import create_app

HOST: Final = "127.0.0.1"  # local only; never bind to all interfaces
DEFAULT_PORT: Final = 8100  # not 8000: SSE on 8000 was held ~15 s here (docs/api.md)
SHUTDOWN_GRACE_S: Final = 3  # open SSE streams never end on their own

log = logging.getLogger("iip_api")


def _port(text: str) -> int:
    if not text.isdigit() or not 0 < int(text) < 65536:
        raise argparse.ArgumentTypeError(f"not a port number: {text!r}")
    return int(text)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="iip-api",
        description=(
            "Serve the read-only API on 127.0.0.1: /api/health, /api/machines (readings, "
            "status), /api/anomalies, /api/analytics/trends, /api/dashboard/summary and the "
            "/api/stream SSE relay. Settings come from MONGO_ROOT_USERNAME, "
            "MONGO_ROOT_PASSWORD, MONGO_PORT, MONGO_DATABASE, REDIS_PORT and IIP_MARTS_DIR; "
            "run with `uv run --env-file .env iip-api`."
        ),
    )
    parser.add_argument("--port", type=_port, default=DEFAULT_PORT, help="default 8100")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args(argv)
    try:
        settings = st.settings_from_env(os.environ if env is None else env)
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    app = create_app(
        st.make_redis(settings),
        st.make_async_redis(settings),
        st.make_mongo(settings),
        database=settings.mongo_database,
        marts_dir=settings.marts_dir,
    )
    uvicorn.run(app, host=HOST, port=args.port, timeout_graceful_shutdown=SHUTDOWN_GRACE_S)
    return 0
