"""`IIP_LOG_FORMAT` in `iip-scorer`."""

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager

import pytest
from iip_scorer import cli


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


def test_json_lines_name_the_command(capsys: pytest.CaptureFixture[str]) -> None:
    with bare_root():
        assert cli.main([], {"IIP_LOG_FORMAT": "json"}) == 1
    [line] = [json.loads(text) for text in capsys.readouterr().err.splitlines()]
    assert (line["service"], line["level"]) == ("iip-scorer", "ERROR")


def test_an_unknown_format_exits_1(caplog: pytest.LogCaptureFixture) -> None:
    assert cli.main([], {"IIP_LOG_FORMAT": "xml"}) == 1
    assert "IIP_LOG_FORMAT must be text or json" in caplog.text
