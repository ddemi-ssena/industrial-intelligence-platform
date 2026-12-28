"""`IIP_LOG_FORMAT` in the processor's four commands, and the fields of the summary event."""

import json
import logging
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from unittest.mock import MagicMock

import pytest
from iip_processor import cli, cli_live_state, cli_load_events, cli_reconcile
from iip_processor import loop as lp

PASSWORD = "s3cret-password-value"
COMMANDS = [
    (cli.main, "iip-processor"),
    (cli_reconcile.main, "iip-reconcile"),
    (cli_live_state.main, "iip-live-state"),
    (cli_load_events.main, "iip-load-events"),
]
Main = Callable[[list[str], dict[str, str]], int]


@contextmanager
def bare_root() -> Iterator[None]:
    """Without pytest's capture handlers, so `main` installs its own on stderr."""
    root = logging.getLogger()
    saved, level = root.handlers[:], root.level
    root.handlers.clear()
    try:
        yield
    finally:
        root.handlers[:] = saved
        root.setLevel(level)


@pytest.mark.parametrize(("main", "service"), COMMANDS)
def test_json_lines_name_the_command(
    capsys: pytest.CaptureFixture[str], main: Main, service: str
) -> None:
    with bare_root():
        assert main([], {"IIP_LOG_FORMAT": "json", "MONGO_ROOT_PASSWORD": PASSWORD}) == 1
    err = capsys.readouterr().err
    [line] = [json.loads(text) for text in err.splitlines()]
    assert (line["service"], line["level"]) == (service, "ERROR")
    assert "MONGO_ROOT_USERNAME" in line["message"] and PASSWORD not in err


@pytest.mark.parametrize(("main", "service"), COMMANDS)
def test_text_stays_the_default(
    capsys: pytest.CaptureFixture[str], main: Main, service: str
) -> None:
    with bare_root():
        assert main([], {}) == 1
    [line] = capsys.readouterr().err.splitlines()
    assert re.match(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} ERROR iip_\w+ MONGO_ROOT_USERNAME", line)


@pytest.mark.parametrize(("main", "service"), COMMANDS)
def test_an_unknown_format_exits_1(
    caplog: pytest.LogCaptureFixture, main: Main, service: str
) -> None:
    assert main([], {"IIP_LOG_FORMAT": "xml"}) == 1
    assert "IIP_LOG_FORMAT must be text or json" in caplog.text


@pytest.fixture
def connected(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """`cli.main` with every connection faked; returns the fake `Processor` class."""
    for name in (
        "make_producer",
        "check_topics",
        "make_client",
        "check_mongo",
        "make_redis_client",
        "check_redis",
        "make_consumer",
        "RedisLiveState",
        "_install_stop_handlers",
    ):
        monkeypatch.setattr(cli, name, MagicMock())
    processor = MagicMock()
    monkeypatch.setattr(cli, "Processor", processor)
    return processor


ENV = {"MONGO_ROOT_USERNAME": "u", "MONGO_ROOT_PASSWORD": PASSWORD, "IIP_LOG_FORMAT": "json"}


def test_the_summary_event_carries_every_counter(
    capsys: pytest.CaptureFixture[str], connected: MagicMock
) -> None:
    stats = lp.Stats(consumed=30, processed=28, rejected=2, rejected_codes={"out_of_range": 2})
    connected.return_value.run.return_value = lp.RunResult(stats, 20.0, unconfirmed=True)
    with bare_root():
        assert cli.main([], ENV) == 2
    lines = [json.loads(text) for text in capsys.readouterr().err.splitlines()]
    [summary] = [line for line in lines if line.get("event") == "summary"]
    assert (summary["consumed"], summary["processed"], summary["retries"]) == (30, 28, 0)
    assert summary["rejected_codes"] == {"out_of_range": 2}
    assert (summary["rate"], summary["elapsed_s"], summary["exit_code"]) == (1.5, 20.0, 2)
    assert summary["message"].startswith("summary: consumed=30 ")
    assert PASSWORD not in json.dumps(lines)


def test_a_fatal_error_is_an_event(
    capsys: pytest.CaptureFixture[str], connected: MagicMock
) -> None:
    connected.return_value.run.side_effect = lp.FatalError("persist failed")
    with bare_root():
        assert cli.main([], ENV) == 1
    last = json.loads(capsys.readouterr().err.splitlines()[-1])
    assert last["event"] == "fatal" and "persist failed" in last["message"]
