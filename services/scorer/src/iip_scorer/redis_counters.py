"""The scorer's Redis counters (ADR-0003, docs/redis.md): one atomic Lua script per anomaly.
Its `SET NX` marker makes every repeat a no-op, so retries and redeliveries never inflate a
counter or publish the anomaly on `live:events` twice."""

from collections.abc import Sequence
from typing import Final

from iip_core.events import SensorEvent
from iip_processor.redis_state import MARKER_TTL_S, SCORER_CLIENT, classify
from redis import Redis
from redis.exceptions import RedisError

CLIENT_NAME: Final = SCORER_CLIENT  # the live-state rebuild refuses to run while it is connected
CHANNEL: Final = "live:events"

# ARGV: event_id, machine_id, marker TTL, channel, the `sensor.anomalies` JSON. The published
# message is that JSON with the machine's new `anomaly_count` put first; it is built in Python, so
# Lua never re-encodes the floats. Without `allow-oom`, a full Redis refuses the whole script up
# front, so it never half-applies an anomaly.
APPLY_SCRIPT: Final = """#!lua
local version = redis.call('GET', 'state:version') or '1'
if not string.match(version, '^[1-9]%d*$') then
  return redis.error_reply('state:version is not a positive integer: ' .. version)
end
if not redis.call('SET', 'applied:anomaly:' .. ARGV[1], '1', 'NX', 'EX', ARGV[3]) then
  return 0
end
local prefix = 'v' .. version .. ':'
local count = redis.call('INCR', prefix .. 'machine:' .. ARGV[2] .. ':anomaly_count')
redis.call('INCR', prefix .. 'dashboard:anomaly_count')
redis.call('PUBLISH', ARGV[4], '{"anomaly_count":' .. count .. ',' .. string.sub(ARGV[5], 2))
return 1
"""


class RedisCounters:
    """The scorer's `LiveCounters`: one pipeline of script calls per batch."""

    def __init__(self, client: Redis, channel: str = CHANNEL) -> None:
        self._client = client
        self._channel = channel  # live tests use a private channel: pub/sub ignores databases
        self._script = client.register_script(APPLY_SCRIPT)

    def apply(self, anomalies: Sequence[tuple[SensorEvent, bytes]]) -> int:
        """Count and publish each anomaly (its event and `sensor.anomalies` JSON) once; return
        how many were newly counted (markers set now)."""
        if not anomalies:
            return 0
        pipe = self._client.pipeline(transaction=False)
        for event, message in anomalies:
            args: list[str | int | bytes] = [
                event.event_id,
                event.machine_id,
                MARKER_TTL_S,
                self._channel,
                message,
            ]
            self._script(keys=[], args=args, client=pipe)
        try:
            results = pipe.execute()
        except RedisError as exc:
            raise classify(exc, "apply Redis anomaly counters") from exc
        return sum(1 for result in results if result == 1)
