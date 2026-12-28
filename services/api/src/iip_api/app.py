"""The FastAPI app: `/api/health`, the machine list, details, stored readings and live status
under `/api/machines`, `/api/anomalies`, the dashboard summary, daily trends and sensor
statistics from the mart exports, model performance from the MLflow registry, and the
`/api/stream` SSE relay (docs/api.md). Clients are injected so tests can pass fakes;
the app only reads."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.responses import StreamingResponse
from iip_core import machines
from iip_core.events import ANALOG_SENSORS, DIGITAL_SENSORS, parse_wire_timestamp
from pydantic import BaseModel
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from redis import Redis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError

from iip_api import __version__, anomalies, history, live, marts, models
from iip_api.settings import DEFAULT_DATABASE, DEFAULT_MARTS_DIR

UNAVAILABLE = "live state unavailable"
INVALID = "live state is invalid; run iip-live-state"
HISTORY_UNAVAILABLE = "history unavailable"
HISTORY_INVALID = "stored readings are invalid; run iip-reconcile"
ANOMALIES_INVALID = "stored anomalies are invalid"
MARTS_MISSING = "analytics not built; run the ELT chain"
MARTS_UNAVAILABLE = "analytics unavailable"
REGISTRY_MISSING = "model registry not configured; set MLFLOW_TRACKING_URI"
REGISTRY_UNAVAILABLE = "model registry unavailable"
DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"
WIRE_PATTERN = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$"
MAX_LIMIT = 1000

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


class Machine(BaseModel):
    machine_id: str
    name: str
    source: str
    simulated: bool


class MachineList(BaseModel):
    items: list[Machine]


class Sensors(BaseModel):
    analog: list[str]
    digital: list[str]


class MachineDetails(Machine):
    sensors: Sensors
    first_reading: str | None
    last_reading: str | None


class ReadingPage(BaseModel):
    machine_id: str
    order: Literal["asc", "desc"]
    limit: int
    items: list[LatestReading]
    next_cursor: str | None


class Anomaly(BaseModel):
    anomaly_id: str
    event_id: str
    machine_id: str
    timestamp: str
    score: float
    model_name: str
    model_version: str
    sensors: dict[str, float | int]


class AnomalyPage(BaseModel):
    order: Literal["asc", "desc"]
    limit: int
    items: list[Anomaly]
    next_cursor: str | None


class TrendDay(BaseModel):
    machine_id: str
    date: str
    reading_count: int
    first_reading: str | None
    last_reading: str | None
    max_gap_seconds: float | None
    in_failure_window: bool
    anomaly_count: int
    avg_oil_temperature: float | None
    avg_motor_current: float | None
    avg_reservoirs: float | None
    comp_on_ratio: float | None


class Trends(BaseModel):
    items: list[TrendDay]
    updated_at: str


class SensorStat(BaseModel):
    machine_id: str
    sensor: str
    kind: Literal["analog", "digital"]
    reading_count: int
    day_count: int
    min: float
    max: float
    avg: float
    stddev: float | None


class SensorStats(BaseModel):
    items: list[SensorStat]
    updated_at: str


class MachineLive(BaseModel):
    machine_id: str
    status: Literal["online", "offline"]


class LiveSummary(BaseModel):
    total_events: int
    anomaly_count: int
    last_update: str | None
    machines: list[MachineLive]


class HistorySummary(BaseModel):
    reading_count: int
    anomaly_count: int
    failure_event_count: int
    day_count: int
    first_reading: str | None
    last_reading: str | None
    updated_at: str


class ModelVersion(BaseModel):
    version: str
    aliases: list[str]
    is_champion: bool
    status: str
    created_at: str
    run_id: str | None
    family: str | None
    metrics: dict[str, float | None]


class ModelPerformance(BaseModel):
    model_name: str
    champion_version: str | None
    versions: list[ModelVersion]


class Summary(BaseModel):
    live: LiveSummary | None
    history: HistorySummary | None
    errors: dict[Literal["live", "history"], str]


class MachineStatus(BaseModel):
    machine_id: str
    status: Literal["online", "offline"]
    total_events: int
    anomaly_count: int
    last_update: str | None
    latest_reading: LatestReading | None


def create_app(
    redis: Redis,
    async_redis: AsyncRedis,
    mongo: MongoClient[dict[str, Any]],
    database: str = DEFAULT_DATABASE,
    marts_dir: Path = DEFAULT_MARTS_DIR,
    channel: str = live.CHANNEL,
    keepalive_s: float = live.KEEPALIVE_S,
    registry: models.Registry | None = None,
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

    readings = mongo[database][history.READINGS]
    events = mongo[database][anomalies.EVENTS]

    def registered(machine_id: str) -> machines.Machine:
        found = machines.machine(machine_id)
        if found is None:
            raise HTTPException(404, f"unknown machine: {machine_id}")
        return found

    def timestamp(name: str, text: str | None) -> datetime | None:
        if text is None:
            return None
        parsed = parse_wire_timestamp(text)
        if parsed is None:
            raise HTTPException(422, f"{name} is not a valid timestamp: {text}")
        return parsed

    def from_mongo(what: str, read: Any) -> Any:
        try:
            return read()
        except PyMongoError as exc:
            log.warning("%s: MongoDB %s", what, type(exc).__name__)
            raise HTTPException(503, HISTORY_UNAVAILABLE) from exc
        except history.InvalidReadingError as exc:
            log.warning("%s: %s", what, exc)
            raise HTTPException(503, HISTORY_INVALID) from exc
        except anomalies.InvalidAnomalyError as exc:
            log.warning("%s: %s", what, exc)
            raise HTTPException(503, ANOMALIES_INVALID) from exc

    def from_marts(what: str, read: Any) -> Any:
        """The mart read, or `HTTPException` 503 naming why it failed."""
        try:
            return read()
        except marts.MartMissingError as exc:
            log.warning("%s: mart %s missing", what, exc)
            raise HTTPException(503, MARTS_MISSING) from exc
        except marts.MartUnavailableError as exc:
            log.warning("%s: mart %s", what, exc)
            raise HTTPException(503, MARTS_UNAVAILABLE) from exc

    def day(name: str, text: str | None) -> date | None:
        if text is None:
            return None
        try:
            return date.fromisoformat(text)
        except ValueError as exc:
            raise HTTPException(422, f"{name} is not a valid date: {text}") from exc

    def day_range(
        machine_id: str | None, start: str | None, end: str | None
    ) -> tuple[date | None, date | None]:
        """The analytics filters, checked: a registered machine and an ordered day range."""
        if machine_id is not None:
            registered(machine_id)
        first, last = day("start", start), day("end", end)
        if first is not None and last is not None and first > last:
            raise HTTPException(422, "start must not be after end")
        return first, last

    def window(start: str | None, end: str | None) -> tuple[datetime | None, datetime | None]:
        lower, upper = timestamp("start", start), timestamp("end", end)
        if lower is not None and upper is not None and lower > upper:
            raise HTTPException(422, "start must not be after end")
        return lower, upper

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

    @app.get("/api/machines", response_model=MachineList)
    def machine_list() -> dict[str, Any]:
        return {"items": [vars(m) for m in machines.MACHINES]}

    @app.get(
        "/api/machines/{machine_id}",
        response_model=MachineDetails,
        responses={
            404: {"description": "Unknown machine"},
            503: {"description": HISTORY_UNAVAILABLE},
        },
    )
    def machine_details(machine_id: str) -> dict[str, Any]:
        found = registered(machine_id)
        first, last = from_mongo("details", lambda: history.bounds(readings, machine_id))
        return {
            **vars(found),
            "sensors": {"analog": list(ANALOG_SENSORS), "digital": list(DIGITAL_SENSORS)},
            "first_reading": first,
            "last_reading": last,
        }

    @app.get(
        "/api/machines/{machine_id}/readings",
        response_model=ReadingPage,
        responses={
            404: {"description": "Unknown machine"},
            422: {"description": "Invalid query parameters"},
            503: {"description": HISTORY_UNAVAILABLE},
        },
    )
    def machine_readings(
        machine_id: str,
        start: Annotated[str | None, Query(pattern=WIRE_PATTERN)] = None,
        end: Annotated[str | None, Query(pattern=WIRE_PATTERN)] = None,
        order: history.Order = "desc",
        limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = 100,
        cursor: Annotated[str | None, Query(pattern=WIRE_PATTERN)] = None,
    ) -> dict[str, Any]:
        registered(machine_id)
        lower, upper = window(start, end)
        after = timestamp("cursor", cursor)
        page = from_mongo(
            "readings",
            lambda: history.read_page(
                readings,
                machine_id,
                order=order,
                limit=limit,
                start=lower,
                end=upper,
                cursor=after,
            ),
        )
        return {
            "machine_id": machine_id,
            "order": order,
            "limit": limit,
            "items": page.items,
            "next_cursor": page.next_cursor,
        }

    @app.get(
        "/api/anomalies",
        response_model=AnomalyPage,
        responses={
            404: {"description": "Unknown machine"},
            422: {"description": "Invalid query parameters"},
            503: {"description": HISTORY_UNAVAILABLE},
        },
    )
    def anomaly_list(
        machine_id: str | None = None,
        start: Annotated[str | None, Query(pattern=WIRE_PATTERN)] = None,
        end: Annotated[str | None, Query(pattern=WIRE_PATTERN)] = None,
        min_score: Annotated[float | None, Query(allow_inf_nan=False)] = None,
        order: history.Order = "desc",
        limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = 100,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        if machine_id is not None:
            registered(machine_id)
        lower, upper = window(start, end)
        try:
            after = None if cursor is None else anomalies.decode_cursor(cursor)
        except anomalies.MalformedCursorError as exc:
            raise HTTPException(422, "cursor is malformed") from exc
        page = from_mongo(
            "anomalies",
            lambda: anomalies.read_page(
                events,
                order=order,
                limit=limit,
                machine_id=machine_id,
                start=lower,
                end=upper,
                min_score=min_score,
                cursor=after,
            ),
        )
        return {
            "order": order,
            "limit": limit,
            "items": page.items,
            "next_cursor": page.next_cursor,
        }

    @app.get(
        "/api/analytics/trends",
        response_model=Trends,
        responses={
            404: {"description": "Unknown machine"},
            422: {"description": "Invalid query parameters"},
            503: {"description": f"{MARTS_MISSING}, or {MARTS_UNAVAILABLE}"},
        },
    )
    def analytics_trends(
        machine_id: str | None = None,
        start: Annotated[str | None, Query(pattern=DATE_PATTERN)] = None,
        end: Annotated[str | None, Query(pattern=DATE_PATTERN)] = None,
    ) -> dict[str, Any]:
        first, last = day_range(machine_id, start, end)
        result: dict[str, Any] = from_marts(
            "trends", lambda: marts.trends(marts_dir, machine_id, first, last)
        )
        return result

    @app.get(
        "/api/analytics/sensor-stats",
        response_model=SensorStats,
        responses={
            404: {"description": "Unknown machine"},
            422: {"description": "Invalid query parameters"},
            503: {"description": f"{MARTS_MISSING}, or {MARTS_UNAVAILABLE}"},
        },
    )
    def analytics_sensor_stats(
        machine_id: str | None = None,
        start: Annotated[str | None, Query(pattern=DATE_PATTERN)] = None,
        end: Annotated[str | None, Query(pattern=DATE_PATTERN)] = None,
    ) -> dict[str, Any]:
        first, last = day_range(machine_id, start, end)
        result: dict[str, Any] = from_marts(
            "sensor stats", lambda: marts.sensor_stats(marts_dir, machine_id, first, last)
        )
        return result

    @app.get(
        "/api/dashboard/summary",
        response_model=Summary,
        responses={503: {"description": "Neither the live state nor the marts can be read"}},
    )
    def dashboard_summary(response: Response) -> dict[str, Any]:
        errors: dict[str, str] = {}
        live_part: dict[str, Any] | None = None
        history_part: dict[str, Any] | None = None
        ids = [m.machine_id for m in machines.MACHINES]
        try:
            live_part = live.read_summary(redis, ids)
        except RedisError as exc:
            log.warning("summary: Redis %s", type(exc).__name__)
            errors["live"] = UNAVAILABLE
        except live.InvalidLiveStateError as exc:
            log.warning("summary: %s", exc)
            errors["live"] = INVALID
        try:
            history_part = from_marts("summary", lambda: marts.history(marts_dir))
        except HTTPException as exc:
            errors["history"] = str(exc.detail)
        if live_part is None and history_part is None:
            response.status_code = 503
        return {"live": live_part, "history": history_part, "errors": errors}

    @app.get(
        "/api/models/performance",
        response_model=ModelPerformance,
        responses={503: {"description": f"{REGISTRY_MISSING}, or {REGISTRY_UNAVAILABLE}"}},
    )
    def model_performance() -> dict[str, Any]:
        if registry is None:
            raise HTTPException(503, REGISTRY_MISSING)
        try:
            return models.performance(registry)
        except models.RegistryUnavailableError as exc:
            log.warning("models: MLflow %s", exc)
            raise HTTPException(503, REGISTRY_UNAVAILABLE) from exc

    @app.get(
        "/api/machines/{machine_id}/status",
        response_model=MachineStatus,
        responses={404: {"description": "Unknown machine"}, 503: {"description": UNAVAILABLE}},
    )
    def machine_status(machine_id: str) -> dict[str, Any]:
        registered(machine_id)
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
