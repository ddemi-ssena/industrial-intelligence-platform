from dataclasses import replace

import pytest
from iip_processor import cli_live_state
from iip_processor import live_state as ls

M = "METROPT_COMPRESSOR_01"
OLD = {"event_id": "mp3-a", "timestamp": "T1", "ts_ms": "1000", "TP2": "1.5"}
NEW = {"event_id": "mp3-b", "timestamp": "T2", "ts_ms": "2000", "TP2": "2.5"}
AHEAD = {**NEW, "event_id": "mp3-z", "ts_ms": "3000"}


def _redis(total: str, latest: ls.Hash | None = NEW) -> ls.Snapshot:
    return ls.Snapshot(1, total, {M: latest})


IDLE = ls.Expected(done=5, entries=5, not_done=(), newest_ms={M: 2000}, latest={M: NEW})
# Two events in flight: the newest reading is stored but not DONE yet.
BUSY = ls.Expected(5, 7, ("mp3-b", "mp3-c"), {M: 2000}, {M: OLD})
EMPTY = ls.Expected(0, 0, (), {}, {})
NO_STATE = ls.Snapshot(1, "none", {})


def _drift(redis: ls.Snapshot, expected: ls.Expected = IDLE) -> list[str]:
    return ls.compare(redis, expected, redis)


def test_a_matching_state_has_no_drift() -> None:
    assert _drift(_redis("string:5")) == []
    assert _drift(NO_STATE, EMPTY) == []


@pytest.mark.parametrize(
    ("redis", "expected_text"),
    [
        (_redis("string:6"), "total_events 6 is above the 5 events"),
        (_redis("string:4"), "total_events 4 is below the 5 DONE events"),
        (_redis("none"), "total_events 0 is below"),
        (_redis("string:five"), "total_events is not an integer"),
        (_redis("hash"), "total_events is not an integer (hash)"),
        (_redis("string:5", OLD), "is T1, older than the newest DONE reading T2"),
        (replace(_redis("string:5"), latest={}), f"latest_reading of {M} is missing"),
        (_redis("string:5", AHEAD), "newer than any stored reading"),
        (_redis("string:5", {**NEW, "TP2": "9"}), "differs from MongoDB in TP2"),
        (_redis("string:5", {**NEW, "extra": "1"}), "differs from MongoDB in extra"),
        (_redis("string:5", {**NEW, "event_id": "garbage"}), "differs from MongoDB in event_id"),
        (
            _redis("string:5", {**NEW, "event_id": "garbage", "TP2": "9"}),
            "differs from MongoDB in TP2, event_id",
        ),
        (
            _redis("string:5", {k: v for k, v in NEW.items() if k != "event_id"}),
            "differs from MongoDB in event_id",
        ),
        (
            _redis("string:5", {"ts_ms": NEW["ts_ms"]}),
            "differs from MongoDB in TP2, event_id, timestamp",
        ),
        (_redis("string:5", {**NEW, "ts_ms": "x"}), "is unreadable"),
        (_redis("string:5", None), "is unreadable"),
    ],
)
def test_each_kind_of_drift_is_one_line(redis: ls.Snapshot, expected_text: str) -> None:
    [line] = _drift(redis)
    assert expected_text in line


def test_a_machine_mongodb_does_not_know_is_drift() -> None:
    redis = ls.Snapshot(1, "string:5", {M: NEW, "GHOST": OLD})
    [line] = _drift(redis)
    assert line.startswith("latest_reading of GHOST") and "newer than any stored" in line


@pytest.mark.parametrize("total", ["string:5", "string:6", "string:7"])
@pytest.mark.parametrize("latest", [OLD, NEW])
def test_events_in_flight_are_not_drift(total: str, latest: ls.Hash) -> None:
    assert _drift(_redis(total, latest), BUSY) == []


@pytest.mark.parametrize("total", ["string:4", "string:8"])
def test_drift_beyond_the_events_in_flight_is_reported(total: str) -> None:
    assert len(_drift(_redis(total), BUSY)) == 1


def test_a_processor_that_advances_during_the_check_is_not_drift() -> None:
    later = {**NEW, "event_id": "mp3-d", "ts_ms": "9000"}
    assert ls.compare(_redis("string:3", OLD), IDLE, _redis("string:900", later)) == []


FLAGGED = replace(IDLE, anomalies={M: 3, "SIM_02": 1})


def _counted(total: str, mine: str = "string:3", other: str = "string:1") -> ls.Snapshot:
    counts = {k: v for k, v in {M: mine, "SIM_02": other}.items() if v != "none"}
    return replace(_redis("string:5"), anomaly_total=total, anomaly_counts=counts)


def test_matching_anomaly_counters_have_no_drift() -> None:
    assert FLAGGED.anomaly_total == 4
    assert _drift(_counted("string:4"), FLAGGED) == []


def test_missing_and_zero_counters_match_no_anomalies() -> None:
    assert _drift(_redis("string:5")) == []
    zero = replace(_redis("string:5"), anomaly_total="string:0", anomaly_counts={M: "string:0"})
    assert _drift(zero) == []


@pytest.mark.parametrize(
    ("redis", "expected_text"),
    [
        (_counted("string:5"), "dashboard anomaly_count 5 is above the 4 anomaly records"),
        (_counted("string:3"), "dashboard anomaly_count 3 is below the 4 anomaly records"),
        (_counted("none"), "dashboard anomaly_count 0 is below"),
        (_counted("string:x"), "dashboard anomaly_count is not an integer (string:x)"),
        (_counted("string:4", mine="string:4"), f"anomaly_count of {M} 4 is above the 3"),
        (_counted("string:4", other="none"), "anomaly_count of SIM_02 0 is below the 1"),
        (_counted("string:4", mine="list"), f"anomaly_count of {M} is not an integer (list)"),
    ],
)
def test_each_anomaly_counter_drift_is_one_line(redis: ls.Snapshot, expected_text: str) -> None:
    [line] = _drift(redis, FLAGGED)
    assert expected_text in line


def test_a_counter_for_a_machine_without_anomalies_is_drift() -> None:
    redis = replace(
        _redis("string:5"), anomaly_total="string:0", anomaly_counts={"GHOST": "string:2"}
    )
    [line] = _drift(redis)
    assert line == "anomaly_count of GHOST 2 is above the 0 anomaly records"


def test_a_scorer_that_advances_during_the_check_is_not_drift() -> None:
    before, after = _counted("string:3", "string:2"), _counted("string:9", "string:8")
    assert ls.compare(before, FLAGGED, after) == []


def test_cli_needs_settings_and_never_shows_the_password(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = "s3cret-password"
    assert cli_live_state.main([], {"MONGO_ROOT_PASSWORD": secret}) == 1
    env = {"MONGO_ROOT_USERNAME": "u", "MONGO_ROOT_PASSWORD": secret, "REDIS_PORT": "x"}
    assert cli_live_state.main([], env) == 1
    assert "MONGO_ROOT_USERNAME not set" in caplog.text and "REDIS_PORT" in caplog.text
    assert secret not in caplog.text


class _Lookup:
    """A readings collection whose `event_id` lookup returns `found`."""

    def __init__(self, *found: dict[str, object]) -> None:
        self.found = list(found)

    def find(self, _filter: object) -> list[dict[str, object]]:
        return self.found


def _copy(id_: int, token: int) -> dict[str, object]:
    return {"_id": id_, "token": token, "event_id": "mp3-b"}


def test_an_empty_lookup_falls_back_to_the_copy_already_seen() -> None:
    seen = _copy(5, 1)
    assert ls._canonical(_Lookup(), "mp3-b", [seen]) is seen  # type: ignore[arg-type]


def test_the_lowest_token_wins_across_seen_and_looked_up_copies() -> None:
    lower = _copy(9, 1)
    lookup = _Lookup(_copy(5, 2), lower)
    assert ls._canonical(lookup, "mp3-b", [_copy(5, 2)]) is lower  # type: ignore[arg-type]
    tie = _Lookup(_copy(3, 1))
    assert ls._canonical(tie, "mp3-b", [_copy(5, 1)])["_id"] == 3  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "text", ["073306", "-0", "+5", " 5", "1" * 4_301, "9223372036854775808", "-9223372036854775809"]
)
def test_values_redis_cannot_increment_are_not_integers(text: str) -> None:
    assert ls._integer(text) is None
    [line] = _drift(_redis(f"string:{text}"))
    assert "total_events is not an integer" in line


@pytest.mark.parametrize("text", ["0", "-5", "9223372036854775807", "-9223372036854775808"])
def test_redis_integers_parse(text: str) -> None:
    assert ls._integer(text) == int(text)
