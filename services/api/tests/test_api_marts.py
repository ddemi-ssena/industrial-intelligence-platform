"""Unit tests of `/api/analytics/trends` and `/api/dashboard/summary`, over mart Parquet files
written into `tmp_path` with the dbt export schemas, and a fake Redis."""

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from iip_api import marts
from iip_api.app import create_app
from iip_core.events import DEFAULT_MACHINE_ID
from redis.exceptions import ConnectionError as RedisConnectionError

MACHINE = DEFAULT_MACHINE_ID
OTHER = "SIM_MACHINE_02"  # not registered; only reachable through stored data
TS = pa.timestamp("us", tz="UTC")

HEALTH_SCHEMA = pa.schema(
    [
        ("machine_id", pa.string()),
        ("reading_date", pa.date32()),
        ("day_reading_count", pa.int64()),
        ("first_reading_at", TS),
        ("last_reading_at", TS),
        ("max_gap_seconds", pa.float64()),
        ("failure_overlap_count", pa.int64()),
        ("in_failure_window", pa.bool_()),
        ("anomaly_count", pa.int64()),
        ("avg_oil_temperature", pa.float64()),
        ("avg_motor_current", pa.float64()),
        ("avg_reservoirs", pa.float64()),
        ("comp_on_ratio", pa.float64()),
    ]
)
MACHINE_SCHEMA = pa.schema(
    [
        ("machine_id", pa.string()),
        ("first_reading_at", TS),
        ("last_reading_at", TS),
        ("reading_count", pa.int64()),
        ("failure_event_count", pa.int64()),
    ]
)
ANOMALY_SCHEMA = pa.schema([("anomaly_id", pa.string()), ("score", pa.float64())])


def _day(day: int, machine: str = MACHINE, **overrides: Any) -> dict[str, Any]:
    row = {
        "machine_id": machine,
        "reading_date": date(2020, 6, day),
        "day_reading_count": 8640,
        "first_reading_at": datetime(2020, 6, day, tzinfo=UTC),
        "last_reading_at": datetime(2020, 6, day, 23, 59, 50, tzinfo=UTC),
        "max_gap_seconds": 10.0,
        "failure_overlap_count": 0,
        "in_failure_window": False,
        "anomaly_count": day,
        "avg_oil_temperature": 62.5,
        "avg_motor_current": 2.25,
        "avg_reservoirs": 8.75,
        "comp_on_ratio": 0.5,
    }
    row.update(overrides)
    return row


def _write(marts_dir: Path, name: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
    marts_dir.mkdir(exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), marts_dir / f"{name}.parquet")


@pytest.fixture
def marts_dir(tmp_path: Path) -> Path:
    path = tmp_path / "marts"
    days = [_day(5), _day(3), _day(4), _day(4, OTHER, max_gap_seconds=None, comp_on_ratio=None)]
    _write(path, marts.HEALTH, days, HEALTH_SCHEMA)
    machine_rows = [
        {
            "machine_id": MACHINE,
            "first_reading_at": datetime(2020, 6, 3, tzinfo=UTC),
            "last_reading_at": datetime(2020, 6, 5, 23, 59, 50, tzinfo=UTC),
            "reading_count": 25920,
            "failure_event_count": 4,
        },
        {
            "machine_id": OTHER,
            "first_reading_at": datetime(2020, 6, 4, tzinfo=UTC),
            "last_reading_at": datetime(2020, 6, 6, tzinfo=UTC),
            "reading_count": 100,
            "failure_event_count": 0,
        },
    ]
    _write(path, marts.MACHINES, machine_rows, MACHINE_SCHEMA)
    anomaly_rows = [{"anomaly_id": f"anomaly:{i}", "score": 0.5} for i in range(7)]
    _write(path, marts.ANOMALIES, anomaly_rows, ANOMALY_SCHEMA)
    return path


class _Pipeline:
    def __init__(self, redis: "_Redis") -> None:
        self.redis = redis
        self.calls: list[Any] = []

    def get(self, key: str) -> None:
        self.calls.append(lambda: self.redis.data.get(key))

    def exists(self, key: str) -> None:
        self.calls.append(lambda: int(key in self.redis.data))

    def execute(self) -> list[Any]:
        return [call() for call in self.calls]


class _Redis:
    def __init__(self, data: dict[str, bytes] | None = None, error: Exception | None = None):
        self.data = data or {}
        self.error = error

    def get(self, key: str) -> bytes | None:
        if self.error:
            raise self.error
        return self.data.get(key)

    def pipeline(self, transaction: bool = True) -> _Pipeline:
        return _Pipeline(self)

    def close(self) -> None: ...


class _Closing:
    def __getitem__(self, name: str) -> dict[str, None]:
        return {"sensor_readings": None, "machine_events": None}

    def close(self) -> None: ...

    async def aclose(self) -> None: ...


LIVE = {
    "v1:dashboard:total_events": b"73306",
    "v1:dashboard:anomaly_count": b"1298",
    "v1:dashboard:last_update": b"1766313804123",
    f"v1:machine:{MACHINE}:status": b"online",
}


def _client(marts_dir: Path, redis: _Redis | None = None) -> TestClient:
    app = create_app(redis or _Redis(LIVE), _Closing(), _Closing(), marts_dir=marts_dir)  # type: ignore[arg-type]
    return TestClient(app)


def _mtime(path: Path) -> str:
    return datetime.fromtimestamp(path.stat().st_mtime, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------- trends


def test_trends_are_daily_rows_ordered_by_date_then_machine(marts_dir: Path) -> None:
    body = _client(marts_dir).get("/api/analytics/trends").json()
    assert [(i["date"], i["machine_id"]) for i in body["items"]] == [
        ("2020-06-03", MACHINE),
        ("2020-06-04", MACHINE),
        ("2020-06-04", OTHER),
        ("2020-06-05", MACHINE),
    ]
    first = body["items"][0]
    assert first == {
        "machine_id": MACHINE,
        "date": "2020-06-03",
        "reading_count": 8640,
        "first_reading": "2020-06-03T00:00:00Z",
        "last_reading": "2020-06-03T23:59:50Z",
        "max_gap_seconds": 10.0,
        "in_failure_window": False,
        "anomaly_count": 3,
        "avg_oil_temperature": 62.5,
        "avg_motor_current": 2.25,
        "avg_reservoirs": 8.75,
        "comp_on_ratio": 0.5,
    }
    other = body["items"][2]
    assert (other["max_gap_seconds"], other["comp_on_ratio"]) == (None, None)
    assert body["updated_at"] == _mtime(marts_dir / "fct_machine_health.parquet")


def test_trends_filter_by_machine_and_inclusive_dates(marts_dir: Path) -> None:
    params = {"machine_id": MACHINE, "start": "2020-06-04", "end": "2020-06-05"}
    body = _client(marts_dir).get("/api/analytics/trends", params=params).json()
    assert [i["date"] for i in body["items"]] == ["2020-06-04", "2020-06-05"]
    assert {i["machine_id"] for i in body["items"]} == {MACHINE}


def test_trends_of_an_empty_range(marts_dir: Path) -> None:
    body = _client(marts_dir).get("/api/analytics/trends", params={"start": "2021-01-01"}).json()
    assert body["items"] == []


def test_trends_of_an_unknown_machine_is_404(marts_dir: Path) -> None:
    response = _client(marts_dir).get("/api/analytics/trends", params={"machine_id": "NOPE"})
    assert response.status_code == 404
    assert response.json() == {"detail": "unknown machine: NOPE"}


@pytest.mark.parametrize(
    ("params", "detail"),
    [
        ({"start": "2020-06-05", "end": "2020-06-04"}, "start must not be after end"),
        ({"end": "2020-02-30"}, "end is not a valid date: 2020-02-30"),
        ({"start": "2020-6-5"}, None),
        ({"start": "2020-06-05T00:00:00Z"}, None),
    ],
)
def test_bad_trend_dates_are_422(marts_dir: Path, params: dict[str, str], detail: str) -> None:
    response = _client(marts_dir).get("/api/analytics/trends", params=params)
    assert response.status_code == 422
    if detail is not None:
        assert response.json() == {"detail": detail}


def test_trends_without_marts_are_503_not_built(tmp_path: Path) -> None:
    response = _client(tmp_path / "missing").get("/api/analytics/trends")
    assert response.status_code == 503
    assert response.json() == {"detail": "analytics not built; run the ELT chain"}


def test_a_corrupt_mart_is_503_unavailable(
    marts_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    (marts_dir / "fct_machine_health.parquet").write_bytes(b"PAR1 half-written")
    response = _client(marts_dir).get("/api/analytics/trends")
    assert response.status_code == 503
    assert response.json() == {"detail": "analytics unavailable"}
    assert "fct_machine_health.parquet" in caplog.text


def test_a_mart_without_a_column_is_503_unavailable(marts_dir: Path) -> None:
    schema = HEALTH_SCHEMA.remove(HEALTH_SCHEMA.get_field_index("anomaly_count"))
    row = {k: v for k, v in _day(3).items() if k != "anomaly_count"}
    _write(marts_dir, marts.HEALTH, [row], schema)
    response = _client(marts_dir).get("/api/analytics/trends")
    assert response.json() == {"detail": "analytics unavailable"}


# ---------------------------------------------------------------- summary


def test_the_summary_has_both_sections(marts_dir: Path) -> None:
    response = _client(marts_dir).get("/api/dashboard/summary")
    assert response.status_code == 200
    assert response.json() == {
        "live": {
            "total_events": 73306,
            "anomaly_count": 1298,
            "last_update": "2025-12-21T10:43:24.123Z",
            "machines": [{"machine_id": MACHINE, "status": "online"}],
        },
        "history": {
            "reading_count": 26020,
            "anomaly_count": 7,
            "failure_event_count": 4,
            "day_count": 4,
            "first_reading": "2020-06-03T00:00:00Z",
            "last_reading": "2020-06-06T00:00:00Z",
            "updated_at": _mtime(marts_dir / "fct_machine_health.parquet"),
        },
        "errors": {},
    }


def test_redis_down_leaves_the_history(marts_dir: Path) -> None:
    body = _client(marts_dir, _Redis(error=RedisConnectionError("down"))).get(
        "/api/dashboard/summary"
    )
    assert body.status_code == 200
    assert body.json()["live"] is None
    assert body.json()["errors"] == {"live": "live state unavailable"}
    assert body.json()["history"]["anomaly_count"] == 7


def test_an_invalid_live_state_leaves_the_history(marts_dir: Path) -> None:
    redis = _Redis({**LIVE, "v1:dashboard:anomaly_count": b"-1"})
    body = _client(marts_dir, redis).get("/api/dashboard/summary").json()
    assert body["live"] is None
    assert body["errors"] == {"live": "live state is invalid; run iip-live-state"}


def test_an_empty_live_state_is_zeros_and_offline(marts_dir: Path) -> None:
    body = _client(marts_dir, _Redis()).get("/api/dashboard/summary").json()
    assert body["live"] == {
        "total_events": 0,
        "anomaly_count": 0,
        "last_update": None,
        "machines": [{"machine_id": MACHINE, "status": "offline"}],
    }


@pytest.mark.parametrize(
    ("damage", "detail"),
    [
        (
            lambda d: (d / "fct_anomaly_events.parquet").unlink(),
            "analytics not built; run the ELT chain",
        ),
        (lambda d: (d / "dim_machine.parquet").write_bytes(b"x"), "analytics unavailable"),
    ],
)
def test_broken_marts_leave_the_live_section(marts_dir: Path, damage: Any, detail: str) -> None:
    damage(marts_dir)
    response = _client(marts_dir).get("/api/dashboard/summary")
    assert response.status_code == 200
    body = response.json()
    assert body["history"] is None and body["errors"] == {"history": detail}
    assert body["live"]["total_events"] == 73306


def test_both_sections_missing_is_503(tmp_path: Path) -> None:
    client = _client(tmp_path / "missing", _Redis(error=RedisConnectionError("down")))
    response = client.get("/api/dashboard/summary")
    assert response.status_code == 503
    assert response.json() == {
        "live": None,
        "history": None,
        "errors": {
            "live": "live state unavailable",
            "history": "analytics not built; run the ELT chain",
        },
    }


def test_empty_marts_give_zero_history(tmp_path: Path) -> None:
    path = tmp_path / "marts"
    _write(path, marts.HEALTH, [], HEALTH_SCHEMA)
    _write(path, marts.MACHINES, [], MACHINE_SCHEMA)
    _write(path, marts.ANOMALIES, [], ANOMALY_SCHEMA)
    history = _client(path).get("/api/dashboard/summary").json()["history"]
    assert {k: v for k, v in history.items() if k != "updated_at"} == {
        "reading_count": 0,
        "anomaly_count": 0,
        "failure_event_count": 0,
        "day_count": 0,
        "first_reading": None,
        "last_reading": None,
    }
    assert _client(path).get("/api/analytics/trends").json()["items"] == []
