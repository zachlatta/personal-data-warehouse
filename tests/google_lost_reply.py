"""What a lost Google reply looks like, for the tests of every reviewed Google write.

``LOSSES`` are the errors a client sees after Google may have acted. ``google_loopback``
is a real HTTP server on 127.0.0.1 that reads a whole write and then closes the socket
without answering, behind the real ``httplib2`` and ``googleapiclient``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
from threading import Thread
from typing import Any
from unittest.mock import MagicMock

from googleapiclient.discovery import build_from_document
from googleapiclient.discovery_cache import get_static_doc
from googleapiclient.errors import HttpError
import httplib2
import pytest

MUTATION_ID = "00000000-0000-4000-8000-000000000001"
ACCOUNT = "user@example.com"


def http_error(status: int) -> HttpError:
    return HttpError(httplib2.Response({"status": str(status)}), b'{"error": {"message": "example"}}')


LOSSES = [
    pytest.param(lambda: TimeoutError("timed out"), id="timeout"),
    pytest.param(lambda: ConnectionResetError("reset by peer"), id="reset"),
    pytest.param(lambda: http_error(503), id="http-503"),
]


class Writes:
    """A fake create/patch method: records each write, then answers from `answers`.

    An answer that is an exception is raised after the write is recorded; the last
    answer repeats.
    """

    def __init__(self, *answers: Any) -> None:
        self.answers = list(answers)
        self.calls: list[dict[str, Any]] = []

    def __call__(self, **kwargs: Any) -> MagicMock:
        def execute(*_args: Any, **_kwargs: Any) -> Any:
            self.calls.append(kwargs)
            answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
            if isinstance(answer, BaseException):
                raise answer
            return answer

        request = MagicMock()
        request.execute.side_effect = execute
        return request


def answer(value: Any) -> Callable[..., MagicMock]:
    """A fake read method: `value`, or `value(**kwargs)`, or raises it."""

    def call(**kwargs: Any) -> MagicMock:
        def execute(*_args: Any, **_kwargs: Any) -> Any:
            result = value(**kwargs) if callable(value) else value
            if isinstance(result, BaseException):
                raise result
            return result

        request = MagicMock()
        request.execute.side_effect = execute
        return request

    return call


def run_until_settled(executor: Any, mutation: dict[str, Any], *, passes: int = 4) -> Any:
    """Execute as the worker does: a retryable failure is claimed and run again."""
    claimed = dict(mutation)
    for _ in range(passes):
        result = executor.execute(claimed)
        if result.status != "failed_retryable":
            return result
        claimed["result_json"] = result.result_json
    return result


class Loopback:
    def __init__(self) -> None:
        self.writes: list[tuple[str, str, bytes]] = []
        self.reads: list[str] = []
        #: What a write gets: None closes the socket unanswered, else (status, body).
        self.replies: list[tuple[int, Any] | None] = [None]
        self.read: Callable[[str], tuple[int, Any]] = lambda path: (404, {"error": {"code": 404}})

    def next_reply(self) -> tuple[int, Any] | None:
        return self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]


@contextmanager
def google_loopback(api: str, version: str) -> Iterator[tuple[Any, Loopback]]:
    state = Loopback()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: Any) -> None:
            pass

        def _reply(self, status: int, body: Any) -> None:
            encoded = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            state.reads.append(self.path)
            self._reply(*state.read(self.path))

        def _write(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            state.writes.append((self.command, self.path, body))
            reply = state.next_reply()
            if reply is None:
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            self._reply(*reply)

        do_POST = do_PUT = do_PATCH = do_DELETE = _write

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        # The root of the API's own description, so uploads come here over http too.
        described = json.loads(get_static_doc(api, version))
        described["rootUrl"] = f"http://127.0.0.1:{server.server_port}/"
        service = build_from_document(described, http=httplib2.Http(proxy_info=None, timeout=10))
        try:
            yield service, state
        finally:
            service.close()
            server.shutdown()
            thread.join(timeout=5)
