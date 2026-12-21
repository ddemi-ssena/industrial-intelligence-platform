from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from iip_core.events import DEFAULT_MACHINE_ID
from iip_processor import cli_load_events as le

COMMITTED = Path(__file__).parents[3] / "data" / "reference" / "failure_intervals.csv"
HEADER = "row,source_nr,start,end,failure,severity,report\n"


def test_the_committed_file_gives_the_four_documented_failures() -> None:
    records = le.read_records(COMMITTED)
    assert [r["_id"] for r in records] == [
        f"failure:{DEFAULT_MACHINE_ID}:{n}" for n in (1, 2, 3, 4)
    ]
    assert {r["failure_type"] for r in records} == {"air_leak"}  # "Air leak" and "Air Leak"
    assert {r["severity"] for r in records} == {"high_stress"}
    assert records[2]["start"] == datetime(2020, 6, 5, 10, tzinfo=UTC)
    assert records[2]["end"] == datetime(2020, 6, 7, 14, 30, tzinfo=UTC)
    assert records[0]["source"] == {
        "file": "failure_intervals.csv",
        "row": 1,
        "source_nr": "#1",
        "failure": "Air leak",
        "severity": "High stress",
        "report": "",
    }
    assert records[3]["source"]["report"] == "Maintenance on 16Jul at 00:00"


class _Events:
    """An in-memory `machine_events` with just the calls `load` makes."""

    def __init__(self, *docs: dict[str, Any]) -> None:
        self.docs = {d["_id"]: d for d in docs}
        self.writes: list[str] = []

    def find(self, query: dict[str, Any], _projection: object = None) -> list[dict[str, Any]]:
        if "_id" in query:
            return [self.docs[i] for i in query["_id"]["$in"] if i in self.docs]
        return [d for d in self.docs.values() if d["event_type"] == query["event_type"]]

    def replace_one(self, query: dict[str, Any], doc: dict[str, Any], *, upsert: bool) -> None:
        assert upsert
        self.writes.append(query["_id"])
        self.docs[query["_id"]] = doc


def test_load_inserts_then_writes_nothing_on_a_repeat() -> None:
    records = le.read_records(COMMITTED)
    events = _Events()
    assert le.load(events, records) == le.LoadResult(4, 0, 0, ())  # type: ignore[arg-type]
    events.writes.clear()
    assert le.load(events, records) == le.LoadResult(0, 0, 4, ())  # type: ignore[arg-type]
    assert events.writes == []


def test_load_replaces_a_changed_record_and_reports_stale_ones_without_deleting() -> None:
    records = le.read_records(COMMITTED)
    ghost = {**records[0], "_id": "failure:OTHER:9"}
    changed = {**records[1], "severity": "low"}
    events = _Events(changed, ghost, {"_id": "anomaly:x", "event_type": "anomaly"})
    result = le.load(events, records)  # type: ignore[arg-type]
    assert result == le.LoadResult(3, 1, 0, ("failure:OTHER:9",))
    assert events.docs[records[1]["_id"]] == records[1]
    assert "failure:OTHER:9" in events.docs


@pytest.mark.parametrize(
    ("content", "message"),
    [
        (None, "cannot read"),
        ("a,b\n1,2\n", "unexpected columns"),
        (HEADER + "1,#1,2020-04-18 00:00:00,2020-04-17 00:00:00,Air leak,High stress,\n", "end"),
        (HEADER + "1,#1,2020-04-18,2020-04-19 00:00:00,Air leak,High stress,\n", "invalid value"),
        (HEADER + "1,#1,2020-04-18 00:00:00,2020-04-19 00:00:00,--,High stress,\n", "normalise"),
        (
            HEADER
            + "1,#1,2020-04-18 00:00:00,2020-04-19 00:00:00,Air leak,High stress,A\n"
            + "1,#2,2020-05-18 00:00:00,2020-05-19 00:00:00,Air leak,High stress,B\n",
            "repeated row numbers: 1",
        ),
    ],
)
def test_a_missing_or_invalid_file_exits_1_without_a_traceback(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, content: str | None, message: str
) -> None:
    path = tmp_path / "failure_intervals.csv"
    if content is not None:
        path.write_text(content, encoding="utf-8")
    env = {"MONGO_ROOT_USERNAME": "u", "MONGO_ROOT_PASSWORD": "s3cret-password"}
    assert le.main(["--file", str(path)], env) == 1
    assert message in caplog.text
    assert "Traceback" not in caplog.text and "s3cret-password" not in caplog.text


def test_missing_credentials_exit_1(caplog: pytest.LogCaptureFixture) -> None:
    assert le.main(["--file", str(COMMITTED)], {}) == 1
    assert "MONGO_ROOT_USERNAME and MONGO_ROOT_PASSWORD not set" in caplog.text
