"""The FastAPI app: `/api/health`, `/api/machines/{machine_id}/status` and the `/api/stream` SSE
relay (docs/api.md). Clients are injected so tests can pass fakes; the app only reads."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import StreamingResponse
from iip_core.events import DEFAULT_MACHINE_ID
from pydantic import BaseModel
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from redis import Redis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError

from iip_api import __version__, live

KNOWN_MACHINES = frozenset({DEFAULT_MACHINE_ID})  # one compressor; the machine list is feature 20
UNAVAILABLE = "live state unavailable"
INVALID = "live state is invalid; run iip-live-state"

log = logging.getLogger("iip_api")

Check = Literal["ok", "unavailable"]


class Health(BaseModel):
    status: Literal["ok", "degraded"]
    checks: dict[str, Check]


class LatestReading(BaseModel):
    event_id: str
    timestamp: str
    processing_version: str
    sensors: dict[str, float | int]


class MachineStatus(BaseModel):
    machine_id: str
    status: Literal["online", "offline"]
    total_events: int
    last_update: str | None
    latest_reading: LatestReading | None


def create_app(
    redis: Redis,
    async_redis: AsyncRedis,
    mongo: MongoClient[dict[str, Any]],
    channel: str = live.CHANNEL,
    keepalive_s: float = live.KEEPALIVE_S,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await async_redis.aclose()
            redis.close()
            mongo.close()

    app = FastAPI(
        title="Industrial Intelligence Platform API", version=__version__, lifespan=lifespan
    )

    def check(name: str, ping: Any) -> Check:
        try:
            ping()
        except (RedisError, PyMongoError) as exc:
            log.warning("health: %s unavailable (%s)", name, type(exc).__name__)
            return "unavailable"
        return "ok"

    @app.get("/api/health", response_model=Health)
    def health(response: Response) -> Health:
        checks: dict[str, Check] = {
            "redis": check("redis", redis.ping),
            "mongodb": check("mongodb", lambda: mongo.admin.command("ping")),
        }
        ok = all(value == "ok" for value in checks.values())
        if not ok:
            response.status_code = 503
        return Health(status="ok" if ok else "degraded", checks=checks)

    @app.get(
        "/api/machines/{machine_id}/status",
        response_model=MachineStatus,
        responses={404: {"description": "Unknown machine"}, 503: {"description": UNAVAILABLE}},
    )
    def machine_status(machine_id: str) -> dict[str, Any]:
        if machine_id not in KNOWN_MACHINES:
            raise HTTPException(404, f"unknown machine: {machine_id}")
        try:
            return live.read_status(redis, machine_id)
        except RedisError as exc:
            log.warning("status: Redis %s", type(exc).__name__)
            raise HTTPException(503, UNAVAILABLE) from exc
        except live.InvalidLiveStateError as exc:
            log.warning("status: %s", exc)
            raise HTTPException(503, INVALID) from exc

    @app.get(
        "/api/stream",
        response_class=StreamingResponse,
        responses={200: {"content": {"text/event-stream": {}}}, 503: {"description": UNAVAILABLE}},
    )
    async def stream() -> StreamingResponse:
        pubsub = async_redis.pubsub()
        try:
            await pubsub.subscribe(channel)
        except RedisError as exc:
            await pubsub.aclose()
            log.warning("stream: Redis %s", type(exc).__name__)
            raise HTTPException(503, UNAVAILABLE) from exc

        async def body() -> AsyncIterator[str]:
            try:
                async for chunk in live.sse_events(pubsub, keepalive_s):
                    yield chunk
            finally:
                await pubsub.aclose()

        return StreamingResponse(
            body(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"}
        )

    return app
