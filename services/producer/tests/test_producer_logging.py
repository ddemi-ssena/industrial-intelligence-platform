"""`IIP_LOG_FORMAT` in `iip-producer`."""

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from iip_producer import cli
from iip_producer.replay import ReplayResult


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


def _lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, object]]:
    return [json.loads(text) for text in capsys.readouterr().err.splitlines()]


def test_json_lines_name_the_command(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("IIP_LOG_FORMAT", "json")
    with bare_root():
        assert cli.main(["--parquet", str(tmp_path / "absent.parquet")]) == 1
    [line] = _lines(capsys)
    assert (line["service"], line["level"]) == ("iip-producer", "ERROR")


def test_the_summary_event_has_numbers_and_booleans(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    for name in ("make_producer", "check_topics", "load_parquet", "_install_stop_handlers"):
        monkeypatch.setattr(cli, name, MagicMock())
    monkeypatch.setattr(cli, "select_rows", MagicMock(return_value=[]))
    monkeypatch.setattr(cli, "iter_rows", MagicMock())
    result = ReplayResult(3, 2, 1, 3, 0, 0, False, None, 1.5)
    monkeypatch.setattr(cli, "replay", MagicMock(return_value=result))
    monkeypatch.setenv("IIP_LOG_FORMAT", "json")
    parquet = tmp_path / "rows.parquet"
    parquet.touch()
    with bare_root():
        assert cli.main(["--parquet", str(parquet)]) == 0
    [summary] = [line for line in _lines(capsys) if line.get("event") == "summary"]
    fields = ("read", "published", "dlq", "delivered", "stopped", "resume_from", "elapsed_s")
    assert [summary[f] for f in fields] == [3, 2, 1, 3, False, None, 1.5]


def test_an_unknown_format_exits_1(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("IIP_LOG_FORMAT", "xml")
    assert cli.main([]) == 1
    assert "IIP_LOG_FORMAT must be text or json" in caplog.text
