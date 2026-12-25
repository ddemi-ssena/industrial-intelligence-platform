"""Unit tests of the machine list, details and readings endpoints, with a fake collection."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient
from iip_api import history
from iip_api.app import create_app
from iip_core.events import ANALOG_SENSORS, DEFAULT_MACHINE_ID, DIGITAL_SENSORS
from pymongo.errors import ServerSelectionTimeoutError

MACHINE = DEFAULT_MACHINE_ID
BASE = datetime(2020, 6, 5, 10, 0, tzinfo=UTC)
URL = f"/api/machines/{MACHINE}/readings"
SECRET = "s3cret-password"


def _doc(second: int, token: int = 1, _id: int | None = None, **overrides: Any) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "_id": second * 10 if _id is None else _id,
        "timestamp": BASE + timedelta(seconds=second),
        "meta": {"machine_id": MACHINE, "source": "metropt3"},
        "event_id": f"mp3-{second:032x}",
        "token": token,
        "processing_version": "1",
    }
    doc.update(dict.fromkeys(ANALOG_SENSORS, 1.5))
    doc.update(dict.fromkeys(DIGITAL_SENSORS, 1))
    doc.update(overrides)
    return doc


def _matches(doc: dict[str, Any], query: dict[str, Any]) -> bool:
    if doc["meta"]["machine_id"] != query["meta.machine_id"]:
        return False
    ts = doc["timestamp"]
    checks = {
        "$gte": lambda b: ts >= b,
        "$gt": lambda b: ts > b,
        "$lte": lambda b: ts <= b,
        "$lt": lambda b: ts < b,
    }
    return all(checks[op](bound) for op, bound in query.get("timestamp", {}).items())


class _Cursor:
    def __init__(self, docs: list[dict[str, Any]]) -> None:
        self.docs = docs
        self.closed = False
        self.read = 0

    def sort(self, key: str, direction: int) -> "_Cursor":
        assert key == "timestamp"
        self.docs.sort(key=lambda d: d["timestamp"], reverse=direction < 0)
        return self

    def batch_size(self, size: int) -> "_Cursor":
        return self

    def __iter__(self) -> Iterator[dict[str, Any]]:
        for doc in self.docs:
            self.read += 1
            yield doc

    def close(self) -> None:
        self.closed = True


class _Readings:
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

    def find_one(
        self, query: dict[str, Any], projection: dict[str, int], sort: list[tuple[str, int]]
    ) -> dict[str, Any] | None:
        if self.error:
            raise self.error
        [(key, direction)] = sort
        found = sorted(
            (d for d in self.docs if _matches(d, query)),
            key=lambda d: d[key],
            reverse=direction < 0,
        )
        return {"_id": found[0]["_id"], "timestamp": found[0]["timestamp"]} if found else None


class _Mongo:
    def __init__(self, readings: _Readings) -> None:
        self.readings = readings

    def __getitem__(self, name: str) -> dict[str, _Readings]:
        assert name == "iip"
        return {history.READINGS: self.readings, "machine_events": None}  # type: ignore[dict-item]

    def close(self) -> None: ...


class _Closing:
    def close(self) -> None: ...

    async def aclose(self) -> None: ...


def _client(readings: _Readings) -> TestClient:
    app = create_app(_Closing(), _Closing(), _Mongo(readings))  # type: ignore[arg-type]
    return TestClient(app)


def _times(body: dict[str, Any]) -> list[str]:
    return [i["timestamp"] for i in body["items"]]


def _wire(second: int) -> str:
    return (BASE + timedelta(seconds=second)).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------- machines


def test_the_machine_list_is_the_registry() -> None:
    response = _client(_Readings(error=ServerSelectionTimeoutError("down"))).get("/api/machines")
    assert response.status_code == 200
    assert response.json() == {
        "items": [
            {
                "machine_id": MACHINE,
                "name": "MetroPT-3 air compressor",
                "source": "metropt3",
                "simulated": False,
            }
        ]
    }


def test_details_report_the_sensors_and_the_stored_range() -> None:
    body = _client(_Readings([_doc(20), _doc(0), _doc(10)])).get(f"/api/machines/{MACHINE}").json()
    assert (body["machine_id"], body["simulated"]) == (MACHINE, False)
    assert body["sensors"] == {"analog": list(ANALOG_SENSORS), "digital": list(DIGITAL_SENSORS)}
    assert (body["first_reading"], body["last_reading"]) == (_wire(0), _wire(20))


def test_details_without_readings_have_null_bounds() -> None:
    body = _client(_Readings()).get(f"/api/machines/{MACHINE}").json()
    assert (body["first_reading"], body["last_reading"]) == (None, None)


@pytest.mark.parametrize("path", ["", "/readings"])
def test_an_unknown_machine_is_404(path: str) -> None:
    response = _client(_Readings()).get(f"/api/machines/OTHER{path}")
    assert response.status_code == 404
    assert response.json() == {"detail": "unknown machine: OTHER"}


@pytest.mark.parametrize("path", ["", "/readings"])
def test_mongodb_down_is_503_without_details(caplog: pytest.LogCaptureFixture, path: str) -> None:
    readings = _Readings(error=ServerSelectionTimeoutError(f"no server {SECRET}"))
    response = _client(readings).get(f"/api/machines/{MACHINE}{path}")
    assert response.status_code == 503
    assert response.json() == {"detail": "history unavailable"}
    assert SECRET not in caplog.text and "ServerSelectionTimeoutError" in caplog.text


# ---------------------------------------------------------------- readings


def test_readings_are_newest_first_by_default() -> None:
    body = _client(_Readings([_doc(s) for s in (0, 10, 20)])).get(URL).json()
    assert body["order"] == "desc" and body["limit"] == 100
    assert _times(body) == [_wire(20), _wire(10), _wire(0)]
    assert body["next_cursor"] is None
    [first, *_] = body["items"]
    assert first["event_id"] == f"mp3-{20:032x}" and first["processing_version"] == "1"
    assert first["sensors"]["COMP"] == 1 and isinstance(first["sensors"]["COMP"], int)
    assert set(first["sensors"]) == {*ANALOG_SENSORS, *DIGITAL_SENSORS}


def test_readings_ascending() -> None:
    body = _client(_Readings([_doc(s) for s in (20, 0, 10)])).get(URL, params={"order": "asc"})
    assert _times(body.json()) == [_wire(0), _wire(10), _wire(20)]


def test_start_and_end_are_inclusive() -> None:
    client = _client(_Readings([_doc(s) for s in range(0, 60, 10)]))
    body = client.get(URL, params={"start": _wire(10), "end": _wire(30), "order": "asc"}).json()
    assert _times(body) == [_wire(10), _wire(20), _wire(30)]


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_cursor_paging_has_no_gap_and_no_repeat(order: str) -> None:
    docs = [_doc(s) for s in range(0, 70, 10)] + [_doc(30, token=2, _id=1)]
    readings = _Readings(docs)
    client = _client(readings)
    seen: list[str] = []
    params: dict[str, Any] = {"order": order, "limit": 3}
    while True:
        body = client.get(URL, params=params).json()
        seen += _times(body)
        if body["next_cursor"] is None:
            break
        assert body["next_cursor"] == seen[-1]
        params["cursor"] = body["next_cursor"]
    expected = [_wire(s) for s in range(0, 70, 10)]
    assert seen == (expected if order == "asc" else expected[::-1])
    assert all(c.closed for c in readings.cursors)


def test_a_full_last_page_has_no_cursor() -> None:
    body = _client(_Readings([_doc(s) for s in (0, 10)])).get(URL, params={"limit": 2}).json()
    assert len(body["items"]) == 2 and body["next_cursor"] is None


def test_copies_collapse_to_the_canonical_one() -> None:
    copies = [
        _doc(10, token=2, _id=1, TP2=9.0),
        _doc(10, token=1, _id=7, TP2=2.0),
        _doc(10, token=1, _id=5, TP2=1.0),
    ]
    body = _client(_Readings([_doc(0), *copies])).get(URL).json()
    assert _times(body) == [_wire(10), _wire(0)]
    assert body["items"][0]["sensors"]["TP2"] == 1.0  # token 1, then the lowest _id


def test_reading_stops_after_the_page() -> None:
    readings = _Readings([_doc(s) for s in range(100)])
    body = _client(readings).get(URL, params={"limit": 1}).json()
    assert len(body["items"]) == 1 and body["next_cursor"] == _wire(99)
    assert readings.cursors[0].read == 2


@pytest.mark.parametrize("limit", [1, 1000])
def test_the_limit_bounds_are_accepted(limit: int) -> None:
    body = _client(_Readings([_doc(0)])).get(URL, params={"limit": limit}).json()
    assert body["limit"] == limit


def test_an_empty_range() -> None:
    body = _client(_Readings([_doc(0)])).get(URL, params={"start": _wire(10)}).json()
    assert (body["items"], body["next_cursor"]) == ([], None)


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 1001},
        {"limit": "x"},
        {"order": "newest"},
        {"start": "2020-06-05 10:00:00"},
        {"end": "2020-06-05T10:00:00"},
        {"cursor": "yesterday"},
    ],
)
def test_bad_parameters_are_422(params: dict[str, Any]) -> None:
    assert _client(_Readings()).get(URL, params=params).status_code == 422


@pytest.mark.parametrize("name", ["start", "end", "cursor"])
def test_an_impossible_date_is_422(name: str) -> None:
    response = _client(_Readings()).get(URL, params={name: "2020-02-30T00:00:00Z"})
    assert response.status_code == 422
    assert response.json() == {"detail": f"{name} is not a valid timestamp: 2020-02-30T00:00:00Z"}


def test_start_after_end_is_422() -> None:
    response = _client(_Readings()).get(URL, params={"start": _wire(10), "end": _wire(0)})
    assert response.status_code == 422
    assert response.json() == {"detail": "start must not be after end"}


@pytest.mark.parametrize(
    "overrides",
    [
        {"token": "1"},
        {"token": True},
        {"token": 0},
        {"event_id": None},
        {"timestamp": "2020-06-05T10:00:00Z"},
        {"timestamp": datetime(2020, 6, 5, 10, 0)},
        {"processing_version": None},
        {"TP2": "1.5"},
        {"TP2": float("nan")},
        {"COMP": 2},
        {"COMP": True},
    ],
)
def test_an_invalid_document_is_503_with_a_hint(overrides: dict[str, Any]) -> None:
    response = _client(_Readings([_doc(0, **overrides)])).get(URL)
    assert response.status_code == 503
    assert response.json() == {"detail": "stored readings are invalid; run iip-reconcile"}


def test_build_page_is_pure() -> None:
    page = history.build_page([_doc(0), _doc(0, token=3, _id=1), _doc(10)], limit=1)
    assert [i["timestamp"] for i in page.items] == [_wire(0)]
    assert page.next_cursor == _wire(0)
    assert history.build_page([], limit=5) == history.Page([], None)
