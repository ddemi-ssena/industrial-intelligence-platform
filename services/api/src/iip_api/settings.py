"""Settings from the environment (`.env`), and the clients built from them.

The API only reads: Redis for the live state (docs/redis.md), MongoDB, the mart exports and the
MLflow registry. The password never appears in `repr`, a log line or a command line.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from pymongo import MongoClient
from redis import Redis
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio.retry import Retry as AsyncRetry
from redis.backoff import NoBackoff
from redis.retry import Retry

REDIS_HOST: Final = "127.0.0.1"  # compose binds to 127.0.0.1; "localhost" tries IPv6 first (2 s)
MONGO_HOST: Final = "localhost"
DEFAULT_REDIS_PORT: Final = 6379
DEFAULT_MONGO_PORT: Final = 27017
DEFAULT_DATABASE: Final = "iip"
DEFAULT_MARTS_DIR: Final = Path("warehouse/marts")  # like dbt: relative to the repository root
TIMEOUT_S: Final = 2.0  # a dead dependency must not hang a request or the health check
CLIENT_NAME: Final = "iip-api"  # never "iip-processor": the rebuild refuses while that is connected
RUN_HINT: Final = "copy .env.example to .env and run `uv run --env-file .env iip-api`"


@dataclass(frozen=True)
class Settings:
    redis_port: int
    mongo_username: str
    mongo_password: str
    mongo_port: int
    mongo_database: str
    redis_db: int = 0  # live tests use database 15
    marts_dir: Path = DEFAULT_MARTS_DIR
    mlflow_tracking_uri: str | None = None  # unset: /api/models/performance answers 503

    def __repr__(self) -> str:  # never show the password, even in a traceback
        return (
            f"Settings(redis_port={self.redis_port}, redis_db={self.redis_db}, "
            f"mongo_username={self.mongo_username!r}, mongo_port={self.mongo_port}, "
            f"mongo_database={self.mongo_database!r}, marts_dir={str(self.marts_dir)!r}, "
            f"mlflow_tracking_uri={self.mlflow_tracking_uri!r})"
        )


def _port(env: Mapping[str, str], name: str, default: int) -> int:
    text = env.get(name) or str(default)
    if not text.isdigit() or not 0 < int(text) < 65536:
        raise ValueError(f"{name} must be a port number, got {text!r}")
    return int(text)


def settings_from_env(env: Mapping[str, str]) -> Settings:
    """Read the `.env` variables; raises `ValueError` naming what is missing or invalid."""
    missing = [n for n in ("MONGO_ROOT_USERNAME", "MONGO_ROOT_PASSWORD") if not env.get(n)]
    if missing:
        raise ValueError(f"{' and '.join(missing)} not set; {RUN_HINT}")
    return Settings(
        redis_port=_port(env, "REDIS_PORT", DEFAULT_REDIS_PORT),
        mongo_username=env["MONGO_ROOT_USERNAME"],
        mongo_password=env["MONGO_ROOT_PASSWORD"],
        mongo_port=_port(env, "MONGO_PORT", DEFAULT_MONGO_PORT),
        mongo_database=env.get("MONGO_DATABASE") or DEFAULT_DATABASE,
        marts_dir=Path(env.get("IIP_MARTS_DIR") or DEFAULT_MARTS_DIR),
        mlflow_tracking_uri=env.get("MLFLOW_TRACKING_URI", "").strip() or None,
    )


def make_redis(settings: Settings) -> Redis:
    return Redis(
        host=REDIS_HOST,
        port=settings.redis_port,
        db=settings.redis_db,
        socket_timeout=TIMEOUT_S,
        socket_connect_timeout=TIMEOUT_S,
        client_name=CLIENT_NAME,
        retry=Retry(NoBackoff(), 0),
    )


def make_async_redis(settings: Settings) -> AsyncRedis:
    # No socket timeout: a subscriber legitimately waits for minutes between messages.
    return AsyncRedis(
        host=REDIS_HOST,
        port=settings.redis_port,
        db=settings.redis_db,
        socket_connect_timeout=TIMEOUT_S,
        client_name=CLIENT_NAME,
        retry=AsyncRetry(NoBackoff(), 0),
    )


def make_mongo(settings: Settings) -> MongoClient[dict[str, Any]]:
    return MongoClient(
        MONGO_HOST,
        settings.mongo_port,
        username=settings.mongo_username,
        password=settings.mongo_password,
        authSource="admin",
        tz_aware=True,
        serverSelectionTimeoutMS=int(TIMEOUT_S * 1000),
        timeoutMS=int(TIMEOUT_S * 1000),
        appname=CLIENT_NAME,
    )
