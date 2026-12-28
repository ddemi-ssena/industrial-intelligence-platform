import json
import logging
import sys
from typing import Any

import pytest
from iip_core.logs import JsonFormatter, log_handler


def _record(message: str = "hello %s", *args: object, **extra: Any) -> logging.LogRecord:
    return logging.getLogger("iip.test").makeRecord(
        "iip.test", logging.WARNING, __file__, 1, message, args or ("you",), None, extra=extra
    )


def _json(record: logging.LogRecord) -> dict[str, Any]:
    line = JsonFormatter("iip-x").format(record)
    assert "\n" not in line and line.isascii()
    parsed: dict[str, Any] = json.loads(line)
    return parsed


def test_base_fields() -> None:
    record = _record()
    record.created = 1_798_474_810.1234
    assert _json(record) == {
        "ts": "2026-12-28T16:20:10.123Z",
        "level": "WARNING",
        "service": "iip-x",
        "logger": "iip.test",
        "message": "hello you",
    }


def test_extra_fields_keep_their_types() -> None:
    out = _json(_record(event="progress", consumed=5, rate=1.5, codes={"a": 2}, stopped=False))
    assert (out["event"], out["consumed"], out["rate"]) == ("progress", 5, 1.5)
    assert out["codes"] == {"a": 2} and out["stopped"] is False


def test_a_base_field_wins_over_an_extra_of_the_same_name() -> None:
    out = _json(_record(service="other", level="low"))
    assert (out["service"], out["level"]) == ("iip-x", "WARNING")


def test_newlines_and_non_ascii_text_survive_on_one_line() -> None:
    assert _json(_record("a\nb %s", "ÖŞ°C"))["message"] == "a\nb ÖŞ°C"


def test_an_exception_becomes_a_field() -> None:
    record = _record()
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        record.exc_info = sys.exc_info()
    exception = _json(record)["exception"]
    assert "Traceback" in exception and "RuntimeError: boom" in exception


def test_values_json_cannot_encode_become_text() -> None:
    assert _json(_record(path=ValueError("x")))["path"] == "x"
    assert _json(_record(score=float("nan"), n=1))["score"] == "nan"
    assert _json(_record(pairs={(1, 2): 3}))["pairs"] == "{(1, 2): 3}"


@pytest.mark.parametrize("env", [{}, {"IIP_LOG_FORMAT": ""}, {"IIP_LOG_FORMAT": "text"}])
def test_text_is_the_default_and_ignores_the_fields(env: dict[str, str]) -> None:
    record = _record(event="progress")
    expected = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s").format(record)
    assert log_handler(env, "iip-x").format(record) == expected
    assert expected.endswith("WARNING iip.test hello you")


def test_json_is_chosen_by_the_environment_and_other_values_are_refused() -> None:
    line = log_handler({"IIP_LOG_FORMAT": "json"}, "iip-x").format(_record())
    assert json.loads(line)["service"] == "iip-x"
    with pytest.raises(ValueError, match="IIP_LOG_FORMAT must be text or json, got 'xml'"):
        log_handler({"IIP_LOG_FORMAT": "xml"}, "iip-x")
