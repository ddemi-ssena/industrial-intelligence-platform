"""The scorer's Redis counters (ADR-0003, docs/redis.md): one atomic Lua script per anomaly.
Its `SET NX` marker makes every repeat a no-op, so retries and redeliveries never inflate a
counter."""

from collections.abc import Sequence
from typing import Final

from iip_core.events import SensorEvent
from iip_processor.redis_state import MARKER_TTL_S, SCORER_CLIENT, classify
from redis import Redis
from redis.exceptions import RedisError

CLIENT_NAME: Final = SCORER_CLIENT  # the live-state rebuild refuses to run while it is connected

# ARGV: event_id, machine_id, marker TTL. Without `allow-oom`, a full Redis refuses the whole
# script up front, so it never half-applies an anomaly.
APPLY_SCRIPT: Final = """#!lua
local version = redis.call('GET', 'state:version') or '1'
if not string.match(version, '^[1-9]%d*$') then
  return redis.error_reply('state:version is not a positive integer: ' .. version)
end
if not redis.call('SET', 'applied:anomaly:' .. ARGV[1], '1', 'NX', 'EX', ARGV[3]) then
  return 0
end
local prefix = 'v' .. version .. ':'
redis.call('INCR', prefix .. 'machine:' .. ARGV[2] .. ':anomaly_count')
redis.call('INCR', prefix .. 'dashboard:anomaly_count')
return 1
"""


class RedisCounters:
    """The scorer's `LiveCounters`: one pipeline of script calls per batch."""

    def __init__(self, client: Redis) -> None:
        self._client = client
        self._script = client.register_script(APPLY_SCRIPT)

    def apply(self, anomalies: Sequence[SensorEvent]) -> int:
        """Count each anomaly once; return how many were newly counted (markers set now)."""
        if not anomalies:
            return 0
        pipe = self._client.pipeline(transaction=False)
        for event in anomalies:
            self._script(
                keys=[], args=[event.event_id, event.machine_id, MARKER_TTL_S], client=pipe
            )
        try:
            results = pipe.execute()
        except RedisError as exc:
            raise classify(exc, "apply Redis anomaly counters") from exc
        return sum(1 for result in results if result == 1)
