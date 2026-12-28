"""Unit checks of the Redis adapter that need no Redis: settings and error classification."""

import socketserver
import threading
from collections.abc import Iterator
from typing import cast

import pytest
from iip_core import events as ev
from iip_processor import loop as lp
from iip_processor import redis_state as rs
from redis import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError


def test_settings_default_to_port_6379_and_database_0() -> None:
    assert rs.settings_from_env({}) == rs.RedisSettings(6379, 0)
    assert rs.settings_from_env({"REDIS_PORT": "6380"}) == rs.RedisSettings(6380, 0)


def test_the_redis_host_follows_the_environment() -> None:
    assert rs.settings_from_env({"REDIS_HOST": ""}).host == "127.0.0.1"
    settings = rs.settings_from_env({"REDIS_HOST": "redis"})
    assert rs.make_client(settings).connection_pool.connection_kwargs["host"] == "redis"

    class Down:
        def ping(self) -> bool:
            raise RedisConnectionError("refused")

    with pytest.raises(rs.StartupError, match="cannot reach Redis at redis:6379"):
        rs.check_redis(cast(Redis, Down()), settings)


@pytest.mark.parametrize("port", ["0", "65536", "abc", "-1", "63 79"])
def test_settings_reject_a_bad_port(port: str) -> None:
    with pytest.raises(ValueError, match="REDIS_PORT"):
        rs.settings_from_env({"REDIS_PORT": port})


@pytest.mark.parametrize(
    "exc",
    [
        RedisConnectionError("Connection refused"),
        RedisTimeoutError("Timeout reading from socket"),
    ],
)
def test_unavailable_or_timed_out_redis_is_retryable(exc: Exception) -> None:
    assert isinstance(rs.classify(exc, "apply"), lp.TransientError)  # type: ignore[arg-type]


def test_any_other_redis_error_is_fatal() -> None:
    err = rs.classify(ResponseError("ERR Error running script"), "apply")
    assert isinstance(err, lp.FatalError)
    assert "ResponseError" in str(err)


class _ScriptErrorServer(socketserver.StreamRequestHandler):
    """Speaks just enough RESP to answer every `EVALSHA` with the server's `script_error`."""

    def handle(self) -> None:
        while header := self.rfile.readline():
            parts = []
            for _ in range(int(header[1:])):
                size = int(self.rfile.readline()[1:])
                parts.append(self.rfile.read(size + 2)[:-2])
            if parts[0] == b"EVALSHA":
                self.wfile.write(self.server.script_error)  # type: ignore[attr-defined]
            elif parts[:2] == [b"SCRIPT", b"EXISTS"]:
                self.wfile.write(b"*1\r\n:1\r\n")
            elif parts[0] == b"HELLO":
                self.wfile.write(b"%1\r\n$5\r\nproto\r\n:3\r\n")
            else:
                self.wfile.write(b"+OK\r\n")


@pytest.fixture
def script_error_server() -> Iterator[socketserver.ThreadingTCPServer]:
    with socketserver.ThreadingTCPServer((rs.DEFAULT_HOST, 0), _ScriptErrorServer) as server:
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield server
        server.shutdown()


@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        (b"-OOM command not allowed when used memory > 'maxmemory'.\r\n", lp.TransientError),
        (b"-ERR Error running script\r\n", lp.FatalError),
    ],
)
def test_script_errors_are_classified_as_the_real_client_raises_them(
    script_error_server: socketserver.ThreadingTCPServer, reply: bytes, expected: type[Exception]
) -> None:
    """The client strips the `OOM` code and the pipeline prefixes the message (F-10), so a
    hand-built exception would not prove anything."""
    script_error_server.script_error = reply  # type: ignore[attr-defined]
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    event = ev.build_event("2030-01-01 00:00:00", values)
    client = rs.make_client(rs.RedisSettings(script_error_server.server_address[1]))
    try:
        with pytest.raises(expected):
            rs.RedisLiveState(client).apply([event])
    finally:
        client.close()


def test_an_empty_batch_makes_no_round_trip() -> None:
    class NoServer:
        def register_script(self, _source: str) -> object:
            return object()

        def pipeline(self, **_kwargs: object) -> object:
            raise AssertionError("no pipeline for an empty batch")

    live = rs.RedisLiveState(NoServer())  # type: ignore[arg-type]
    assert live.apply([]) == 0


def test_the_client_does_not_retry_on_its_own() -> None:
    client = rs.make_client(rs.RedisSettings(6379))
    try:
        retry = client.get_retry()
        assert retry is not None and retry.get_retries() == 0
    finally:
        client.close()
