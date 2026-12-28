"""`iip-api`: serve the API, on 127.0.0.1 by default (docs/api.md).

Run with `uv run --env-file .env iip-api [--port N]`. The API starts even when Redis or MongoDB
is down; `/api/health` then reports `degraded`. Exit 1 on invalid settings.
"""

import argparse
import logging
import os
from collections.abc import Mapping, Sequence
from typing import Final

import uvicorn
from iip_core.logs import JsonFormatter, log_handler
from mlflow.tracking import MlflowClient
from uvicorn.config import LOGGING_CONFIG

from iip_api import settings as st
from iip_api.app import create_app

# Local only. The container passes `--host 0.0.0.0`, and compose publishes it on 127.0.0.1.
DEFAULT_HOST: Final = "127.0.0.1"
DEFAULT_PORT: Final = 8100  # not 8000: SSE on 8000 was held ~15 s here (docs/api.md)
SHUTDOWN_GRACE_S: Final = 3  # open SSE streams never end on their own
# MLflow retries an unreachable server for about two minutes by default; a request should get
# its 503 within seconds instead. An explicit setting in the environment wins.
MLFLOW_DEFAULTS: Final = {
    "MLFLOW_HTTP_REQUEST_MAX_RETRIES": "0",
    "MLFLOW_HTTP_REQUEST_TIMEOUT": "5",
}

log = logging.getLogger("iip_api")


def _port(text: str) -> int:
    if not text.isdigit() or not 0 < int(text) < 65536:
        raise argparse.ArgumentTypeError(f"not a port number: {text!r}")
    return int(text)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="iip-api",
        description=(
            "Serve the read-only API: /api/health, /api/machines (readings, "
            "status), /api/anomalies, /api/analytics/trends, "
            "/api/analytics/sensor-stats, /api/dashboard/summary, /api/models/performance "
            "and the /api/stream SSE relay. Settings come from "
            "MONGO_ROOT_USERNAME, MONGO_ROOT_PASSWORD, MONGO_HOST, MONGO_PORT, MONGO_DATABASE, "
            "REDIS_HOST, REDIS_PORT, IIP_MARTS_DIR and MLFLOW_TRACKING_URI; run with "
            "`uv run --env-file .env iip-api`."
        ),
    )
    parser.add_argument(
        "--host", default=DEFAULT_HOST, help="default 127.0.0.1 (this machine only)"
    )
    parser.add_argument("--port", type=_port, default=DEFAULT_PORT, help="default 8100")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    env = os.environ if env is None else env
    try:
        handler = log_handler(env, "iip-api")
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    # In JSON mode uvicorn must not install its own text handlers: its startup and access lines
    # then reach the root handler like every other line.
    uvicorn_logs = None if isinstance(handler.formatter, JsonFormatter) else LOGGING_CONFIG
    args = parse_args(argv)
    try:
        settings = st.settings_from_env(env)
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    for name, value in MLFLOW_DEFAULTS.items():
        os.environ.setdefault(name, value)
    uri = settings.mlflow_tracking_uri
    app = create_app(
        st.make_redis(settings),
        st.make_async_redis(settings),
        st.make_mongo(settings),
        database=settings.mongo_database,
        marts_dir=settings.marts_dir,
        registry=None if uri is None else MlflowClient(tracking_uri=uri),
    )
    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        timeout_graceful_shutdown=SHUTDOWN_GRACE_S,
        log_config=uvicorn_logs,
    )
    return 0
