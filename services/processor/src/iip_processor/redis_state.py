"""Redis live state (ADR-0003, docs/redis.md): one atomic Lua script per event, applied between
PERSISTED and DONE. The script's `SET NX` marker makes every repeat a no-op, so retries and
redeliveries never inflate a counter."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from iip_core.events import SensorEvent
from iip_core.processing import live_delta, live_fields
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import OutOfMemoryError, RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError
from redis.retry import Retry

from iip_processor.loop import FatalError, TransientError

# Compose binds Redis to 127.0.0.1; "localhost" tries IPv6 first (2 s). Containers set REDIS_HOST.
DEFAULT_HOST: Final = "127.0.0.1"
DEFAULT_PORT: Final = 6379
SOCKET_TIMEOUT_S: Final = 5.0
PROCESSOR_CLIENT: Final = "iip-processor"  # the rebuild refuses to run while it is connected
SCORER_CLIENT: Final = "iip-scorer"  # the scorer's anomaly counters; the same applies
MARKER_TTL_S: Final = 86_400  # covers apply -> DONE (ADR-0003)
STATUS_TTL_S: Final = 60  # heartbeat: an absent status key means offline
CHANNEL: Final = "live:events"
START_HINT: Final = "start it with `docker compose --profile core up -d`"

# ARGV: event_id, machine_id, ts_ms, delta JSON, marker TTL, status TTL, then hash field pairs.
# The shebang (without `allow-oom`) makes Redis refuse the whole script up front when
# `maxmemory` is reached, so a full Redis never half-applies an event.
APPLY_SCRIPT: Final = """#!lua
local version = redis.call('GET', 'state:version') or '1'
if not string.match(version, '^[1-9]%d*$') then
  return redis.error_reply('state:version is not a positive integer: ' .. version)
end
local event_id, machine_id, ts_ms = ARGV[1], ARGV[2], tonumber(ARGV[3])
if not redis.call('SET', 'applied:reading:' .. event_id, '1', 'NX', 'EX', ARGV[5]) then
  return 0
end
local prefix = 'v' .. version .. ':'
local machine = prefix .. 'machine:' .. machine_id .. ':'
local total = redis.call('INCR', prefix .. 'dashboard:total_events')
local stored = redis.call('HGET', machine .. 'latest_reading', 'ts_ms')
local newer = (not stored) or ts_ms > tonumber(stored)
if newer then
  redis.call('DEL', machine .. 'latest_reading')
  redis.call('HSET', machine .. 'latest_reading', unpack(ARGV, 7))
end
redis.call('SET', machine .. 'status', 'online', 'EX', ARGV[6])
local now = redis.call('TIME')
redis.call('SET', prefix .. 'dashboard:last_update',
  now[1] .. string.format('%03d', math.floor(tonumber(now[2]) / 1000)))
redis.call('PUBLISH', 'live:events', '{"total_events":' .. total .. ',"newer":' ..
  (newer and 'true' or 'false') .. ',' .. string.sub(ARGV[4], 2))
return 1
"""


class StartupError(Exception):
    """Redis is unreachable; the message says how to fix it."""


@dataclass(frozen=True)
class RedisSettings:
    port: int
    db: int = 0  # live tests use database 15; the processor always uses 0
    host: str = DEFAULT_HOST


def settings_from_env(env: Mapping[str, str]) -> RedisSettings:
    """Read `REDIS_HOST` and `REDIS_PORT`; raises `ValueError` when the port is not a number."""
    port_text = env.get("REDIS_PORT") or str(DEFAULT_PORT)
    if not port_text.isdigit() or not 0 < int(port_text) < 65536:
        raise ValueError(f"REDIS_PORT must be a port number, got {port_text!r}")
    return RedisSettings(int(port_text), host=env.get("REDIS_HOST") or DEFAULT_HOST)


def make_client(settings: RedisSettings, client_name: str = PROCESSOR_CLIENT) -> Redis:
    return Redis(
        host=settings.host,
        port=settings.port,
        db=settings.db,
        socket_timeout=SOCKET_TIMEOUT_S,
        socket_connect_timeout=SOCKET_TIMEOUT_S,
        client_name=client_name,
        # No hidden client retries: an outage must surface as `TransientError`, so the loop's
        # backoff (which counts retries and honours Ctrl+C) is the only retry policy.
        retry=Retry(NoBackoff(), 0),
    )


def check_redis(client: Redis, settings: RedisSettings) -> None:
    try:
        client.ping()
    except (RedisConnectionError, RedisTimeoutError) as exc:
        raise StartupError(
            f"cannot reach Redis at {settings.host}:{settings.port} ({type(exc).__name__}); "
            f"{START_HINT}"
        ) from exc


def classify(exc: RedisError, what: str) -> TransientError | FatalError:
    """Unavailable, timed out or full (`noeviction` rejects writes with OOM) are retryable:
    the batch waits without DONE or an offset commit. Anything else is a bug and stops."""
    if isinstance(exc, (RedisConnectionError, RedisTimeoutError)):
        return TransientError(f"{what}: Redis unavailable or timed out ({type(exc).__name__})")
    if isinstance(exc, OutOfMemoryError):
        return TransientError(f"{what}: Redis is full (maxmemory, noeviction); waiting")
    return FatalError(f"{what} failed ({type(exc).__name__}: {exc})")


class RedisLiveState:
    """The processor's `LiveState`: one pipeline of script calls per batch."""

    def __init__(self, client: Redis) -> None:
        self._client = client
        self._script = client.register_script(APPLY_SCRIPT)

    def apply(self, events: Sequence[SensorEvent]) -> int:
        """Apply each event once; return how many were newly applied (markers set now)."""
        if not events:
            return 0
        pipe = self._client.pipeline(transaction=False)
        for event in events:
            fields = live_fields(event)
            pairs = [part for item in fields.items() for part in item]
            self._script(
                keys=[],
                args=[
                    event.event_id,
                    event.machine_id,
                    fields["ts_ms"],
                    live_delta(event),
                    MARKER_TTL_S,
                    STATUS_TTL_S,
                    *pairs,
                ],
                client=pipe,
            )
        try:
            results = pipe.execute()
        except RedisError as exc:
            raise classify(exc, "apply Redis live state") from exc
        return sum(1 for result in results if result == 1)
