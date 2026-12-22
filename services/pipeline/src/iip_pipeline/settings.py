"""Settings from the environment, and the read-only MongoDB client built from them.

Inside the Airflow containers the compose file sets `MONGO_HOST=mongo` and `IIP_RAW_DIR`; on
the host the defaults are `localhost` and `warehouse/raw`. The password never appears in
`repr`, a log line or a command line.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from pymongo import MongoClient

DEFAULT_HOST: Final = "localhost"
DEFAULT_PORT: Final = 27017
DEFAULT_DATABASE: Final = "iip"
DEFAULT_RAW_DIR: Final = Path("warehouse/raw")
CONNECT_TIMEOUT_MS: Final = 2000  # a missing MongoDB fails fast
SOCKET_TIMEOUT_MS: Final = 60_000  # one batch of a long snapshot may take a while, never forever
APP_NAME: Final = "iip-pipeline"
HINT: Final = "copy .env.example to .env (compose passes it to the Airflow containers)"


@dataclass(frozen=True)
class Settings:
    mongo_username: str
    mongo_password: str
    mongo_host: str
    mongo_port: int
    mongo_database: str
    raw_dir: Path

    def __repr__(self) -> str:  # never show the password, even in a traceback
        return (
            f"Settings(mongo_username={self.mongo_username!r}, mongo_host={self.mongo_host!r}, "
            f"mongo_port={self.mongo_port}, mongo_database={self.mongo_database!r}, "
            f"raw_dir={self.raw_dir.as_posix()!r})"
        )


def settings_from_env(env: Mapping[str, str]) -> Settings:
    """Read the environment; raises `ValueError` naming what is missing or invalid."""
    missing = [n for n in ("MONGO_ROOT_USERNAME", "MONGO_ROOT_PASSWORD") if not env.get(n)]
    if missing:
        raise ValueError(f"{' and '.join(missing)} not set; {HINT}")
    port = env.get("MONGO_PORT") or str(DEFAULT_PORT)
    if not port.isdigit() or not 0 < int(port) < 65536:
        raise ValueError(f"MONGO_PORT must be a port number, got {port!r}")
    return Settings(
        mongo_username=env["MONGO_ROOT_USERNAME"],
        mongo_password=env["MONGO_ROOT_PASSWORD"],
        mongo_host=env.get("MONGO_HOST") or DEFAULT_HOST,
        mongo_port=int(port),
        mongo_database=env.get("MONGO_DATABASE") or DEFAULT_DATABASE,
        raw_dir=Path(env.get("IIP_RAW_DIR") or DEFAULT_RAW_DIR),
    )


def make_mongo(settings: Settings) -> MongoClient[dict[str, Any]]:
    # No `timeoutMS`: it would bound the whole snapshot cursor, not one round trip.
    return MongoClient(
        settings.mongo_host,
        settings.mongo_port,
        username=settings.mongo_username,
        password=settings.mongo_password,
        authSource="admin",
        tz_aware=True,
        serverSelectionTimeoutMS=CONNECT_TIMEOUT_MS,
        connectTimeoutMS=CONNECT_TIMEOUT_MS,
        socketTimeoutMS=SOCKET_TIMEOUT_MS,
        appname=APP_NAME,
    )
