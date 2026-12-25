"""Unit tests of `GET /api/anomalies`, with a fake `machine_events` collection."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient
from iip_api import anomalies
from iip_api.app import create_app
from iip_core.events import ANALOG_SENSORS, DEFAULT_MACHINE_ID, DIGITAL_SENSORS
from pymongo.errors import ServerSelectionTimeoutError

MACHINE = DEFAULT_MACHINE_ID
OTHER = "SIM_MACHINE_02"  # not registered: only reachable through stored data
BASE = datetime(2020, 6, 5, 10, 0, tzinfo=UTC)
URL = "/api/anomalies"


def _doc(
    second: int, machine: str = MACHINE, score: float = 0.5, **overrides: Any
) -> dict[str, Any]:
    event_id = f"mp3-{second:028x}{0 if machine == MACHINE else 1:04x}"
    doc: dict[str, Any] = {
        "_id": f"anomaly:{event_id}",
        "machine_id": machine,
        "event_type": "anomaly",
        "timestamp": BASE + timedelta(seconds=second),
        "event_id": event_id,
        "score": score,
        "model_name": "iip_anomaly_detector",
        "model_version": "1",
        "sensor_data": {
            **dict.fromkeys(ANALOG_SENSORS, 1.5),
            **dict.fromkeys(DIGITAL_SENSORS, 1),
        },
    }
    doc.update(overrides)
    return doc


FAILURE = {
    "_id": "failure:x:1",
    "machine_id": MACHINE,
    "event_type": "failure",
    "timestamp": BASE,
}

_OPS = {
    "$gte": lambda v, b: v >= b,
    "$gt": lambda v, b: v > b,
    "$lte": lambda v, b: v <= b,
    "$lt": lambda v, b: v < b,
}


def _matches(doc: dict[str, Any], query: dict[str, Any]) -> bool:
    for key, cond in query.items():
        if key == "$or":
            if not any(_matches(doc, part) for part in cond):
                return False
        elif isinstance(cond, dict):
            if not all(_OPS[op](doc.get(key), bound) for op, bound in cond.items()):
                return False
        elif doc.get(key) != cond:
            return False
    return True


class _Cursor:
    def __init__(self, docs: list[dict[str, Any]]) -> None:
        self.docs = docs
        self.closed = False
        self.read = 0

    def sort(self, keys: list[tuple[str, int]]) -> "_Cursor":
        for key, direction in reversed(keys):
            self.docs.sort(key=lambda d: d[key], reverse=direction < 0)
        return self

    def batch_size(self, size: int) -> "_Cursor":
        return self

    def __iter__(self) -> Iterator[dict[str, Any]]:
        for doc in self.docs:
            self.read += 1
            yield doc

    def close(self) -> None:
        self.closed = True


class _Events:
    def __init__(self, docs: list[dict[str, Any]] | None = None, error: Exception | None = None):
        self.docs = docs or []
        self.error = error
        self.cursors: list[_Cursor] = []

    def find(self, query: dict[str, Any]) -> _Cursor:
        if self.error:
            raise self.error
        cursor = _Cursor([d for d in self.docs if _matches(d, query)])
        self.cursors.append(cursor)
        return cursor


class _Mongo:
    def __init__(self, events: _Events) -> None:
        self.events = events

    def __getitem__(self, name: str) -> dict[str, Any]:
        return {"sensor_readings": None, anomalies.EVENTS: self.events}

    def close(self) -> None: ...


class _Closing:
    def close(self) -> None: ...

    async def aclose(self) -> None: ...


def _client(events: _Events) -> TestClient:
    return TestClient(create_app(_Closing(), _Closing(), _Mongo(events)))  # type: ignore[arg-type]


def _wire(second: int) -> str:
    return (BASE + timedelta(seconds=second)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _times(body: dict[str, Any]) -> list[str]:
    return [i["timestamp"] for i in body["items"]]


def test_anomalies_are_newest_first_and_failures_are_excluded() -> None:
    body = _client(_Events([_doc(0), _doc(20), FAILURE, _doc(10)])).get(URL).json()
    assert (body["order"], body["limit"], body["next_cursor"]) == ("desc", 100, None)
    assert _times(body) == [_wire(20), _wire(10), _wire(0)]
    first = body["items"][0]
    assert first["anomaly_id"] == f"anomaly:{first['event_id']}"
    assert (first["machine_id"], first["score"]) == (MACHINE, 0.5)
    assert (first["model_name"], first["model_version"]) == ("iip_anomaly_detector", "1")
    assert set(first["sensors"]) == {*ANALOG_SENSORS, *DIGITAL_SENSORS}
    assert first["sensors"]["COMP"] == 1 and isinstance(first["sensors"]["COMP"], int)


def test_ascending_order() -> None:
    body = _client(_Events([_doc(20), _doc(0)])).get(URL, params={"order": "asc"}).json()
    assert _times(body) == [_wire(0), _wire(20)]


def test_time_and_score_filters() -> None:
    docs = [_doc(0, score=0.9), _doc(10, score=0.2), _doc(20, score=0.6), _doc(30, score=0.95)]
    params: dict[str, Any] = {"start": _wire(10), "end": _wire(30), "min_score": 0.6}
    body = _client(_Events(docs)).get(URL, params=params).json()
    assert _times(body) == [_wire(30), _wire(20)]


def test_the_machine_filter() -> None:
    client = _client(_Events([_doc(0), _doc(0, machine=OTHER)]))
    body = client.get(URL, params={"machine_id": MACHINE}).json()
    assert [i["machine_id"] for i in body["items"]] == [MACHINE]
    assert len(client.get(URL).json()["items"]) == 2


def test_an_unknown_machine_filter_is_404() -> None:
    response = _client(_Events()).get(URL, params={"machine_id": "NOPE"})
    assert response.status_code == 404
    assert response.json() == {"detail": "unknown machine: NOPE"}


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_cursor_paging_has_no_gap_and_no_repeat(order: str) -> None:
    docs = [_doc(s) for s in range(0, 50, 10)] + [_doc(s, machine=OTHER) for s in (10, 20, 40)]
    events = _Events(docs)
    client = _client(events)
    seen: list[str] = []
    params: dict[str, Any] = {"order": order, "limit": 3}
    while True:
        body = client.get(URL, params=params).json()
        seen += [i["anomaly_id"] for i in body["items"]]
        if body["next_cursor"] is None:
            break
        params["cursor"] = body["next_cursor"]
    rank = sorted(docs, key=lambda d: (d["timestamp"], d["_id"]), reverse=order == "desc")
    assert seen == [d["_id"] for d in rank]
    assert all(c.closed for c in events.cursors)


def test_reading_stops_after_the_page() -> None:
    events = _Events([_doc(s) for s in range(50)])
    body = _client(events).get(URL, params={"limit": 2}).json()
    assert len(body["items"]) == 2 and body["next_cursor"] is not None
    assert events.cursors[0].read == 3


@pytest.mark.parametrize("limit", [1, 1000])
def test_the_limit_bounds_are_accepted(limit: int) -> None:
    assert _client(_Events([_doc(0)])).get(URL, params={"limit": limit}).json()["limit"] == limit


def test_an_empty_result() -> None:
    body = _client(_Events([FAILURE])).get(URL).json()
    assert (body["items"], body["next_cursor"]) == ([], None)


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 1001},
        {"order": "newest"},
        {"min_score": "x"},
        {"min_score": "nan"},
        {"min_score": "inf"},
        {"start": "2020-06-05 10:00:00"},
        {"end": "yesterday"},
    ],
)
def test_bad_parameters_are_422(params: dict[str, Any]) -> None:
    assert _client(_Events()).get(URL, params=params).status_code == 422


def test_an_impossible_date_is_422() -> None:
    response = _client(_Events()).get(URL, params={"end": "2020-02-30T00:00:00Z"})
    assert response.json() == {"detail": "end is not a valid timestamp: 2020-02-30T00:00:00Z"}


def test_start_after_end_is_422() -> None:
    response = _client(_Events()).get(URL, params={"start": _wire(10), "end": _wire(0)})
    assert response.status_code == 422
    assert response.json() == {"detail": "start must not be after end"}


@pytest.mark.parametrize(
    "cursor",
    [
        "!!!",
        "bm90LWEtY3Vyc29y",  # "not-a-cursor"
        anomalies.encode_cursor("2020-06-05 10:00:00", "anomaly:x"),
        anomalies.encode_cursor("2020-06-05T10:00:00Z", "failure:x"),
    ],
)
def test_a_malformed_cursor_is_422(cursor: str) -> None:
    response = _client(_Events()).get(URL, params={"cursor": cursor})
    assert response.status_code == 422
    assert response.json() == {"detail": "cursor is malformed"}


def test_mongodb_down_is_503(caplog: pytest.LogCaptureFixture) -> None:
    response = _client(_Events(error=ServerSelectionTimeoutError("no server"))).get(URL)
    assert response.status_code == 503
    assert response.json() == {"detail": "history unavailable"}
    assert "ServerSelectionTimeoutError" in caplog.text


@pytest.mark.parametrize(
    "overrides",
    [
        {"_id": "failure:x"},
        {"timestamp": "2020-06-05T10:00:00Z"},
        {"score": float("nan")},
        {"score": True},
        {"model_version": ""},
        {"event_id": None},
        {"sensor_data": None},
        {"sensor_data": {"TP2": 1.0}},
    ],
)
def test_an_invalid_record_is_503(overrides: dict[str, Any]) -> None:
    response = _client(_Events([_doc(0, **overrides)])).get(URL)
    assert response.status_code == 503
    assert response.json() == {"detail": "stored anomalies are invalid"}


def test_the_cursor_round_trips() -> None:
    text = anomalies.encode_cursor(_wire(5), "anomaly:mp3-abc")
    assert anomalies.decode_cursor(text) == anomalies.Cursor(
        BASE + timedelta(seconds=5), "anomaly:mp3-abc"
    )
    assert "=" not in text and "/" not in text and "+" not in text
