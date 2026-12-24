"""A local model gateway that speaks just enough of the Responses API for Codex.

It checks the bearer token the way the real gateway does and answers from a
script, so the whole gateway path (host settings, mounted token, entrypoint,
the image's real Codex, the model provider flags) runs with no real token.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import Any


@dataclass(frozen=True)
class GatewayRequest:
    method: str
    path: str
    authorized: bool
    body: Mapping[str, Any]


def assistant_message(text: str) -> dict[str, Any]:
    return {
        "type": "message",
        "role": "assistant",
        "id": "msg_stub",
        "content": [{"type": "output_text", "text": text, "annotations": []}],
    }


def run_command(command: str) -> dict[str, Any]:
    """Codex's tool call for one shell command: a script for its JavaScript `exec` tool."""
    script = f"const result = await tools.exec_command({json.dumps({'cmd': command})}); text(result.output);"
    return {
        "type": "custom_tool_call",
        "id": "ctc_stub",
        "call_id": "call_stub",
        "namespace": "functions",
        "name": "exec",
        "input": script,
    }


class StubModelGateway:
    """Serves one scripted output item per model request, repeating the last.

    A script entry is an output item, or a callable given the request body that
    returns one, which runs while the agent container is up.
    """

    PATH_PREFIX = "/openai/v1"

    def __init__(self, *, token: str, script: Sequence[Any] = (), status: int = 200) -> None:
        self.requests: list[GatewayRequest] = []
        self._token = token
        self._script = list(script) or [assistant_message("{}")]
        self._status = status
        self._lock = threading.Lock()
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: object) -> None:
                return

            def do_GET(self) -> None:
                stub._handle(self)

            def do_POST(self) -> None:
                stub._handle(self)

        self._server = ThreadingHTTPServer(("0.0.0.0", 0), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def base_url(self, host: str = "host.docker.internal") -> str:
        return f"http://{host}:{self._server.server_address[1]}{self.PATH_PREFIX}"

    def model_requests(self) -> list[GatewayRequest]:
        return [item for item in self.requests if item.path == f"{self.PATH_PREFIX}/responses"]

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=10)

    def __enter__(self) -> StubModelGateway:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def _handle(self, handler: BaseHTTPRequestHandler) -> None:
        raw = handler.rfile.read(int(handler.headers.get("Content-Length") or 0))
        try:
            body = json.loads(raw) if raw else {}
        except ValueError:
            body = {}
        path = handler.path.split("?", 1)[0]
        authorized = handler.headers.get("Authorization") == f"Bearer {self._token}"
        with self._lock:
            self.requests.append(GatewayRequest(handler.command, path, authorized, body))
            turn = len(self.model_requests())
        if not authorized:
            return self._send_json(handler, 401, {"error": {"message": "stub gateway refused the token"}})
        if handler.command != "POST" or path != f"{self.PATH_PREFIX}/responses":
            return self._send_json(handler, 404, {"error": {"message": "not found"}})
        if self._status != 200:
            return self._send_json(handler, self._status, {"error": {"message": "stub gateway is failing"}})
        entry = self._script[min(turn, len(self._script)) - 1]
        self._send_turn(handler, turn, entry(body) if callable(entry) else entry)

    @staticmethod
    def _send_json(handler: BaseHTTPRequestHandler, status: int, payload: Mapping[str, Any]) -> None:
        encoded = json.dumps(payload).encode()
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(encoded)))
        handler.end_headers()
        handler.wfile.write(encoded)

    @staticmethod
    def _send_turn(handler: BaseHTTPRequestHandler, turn: int, item: Mapping[str, Any]) -> None:
        response_id = f"resp_stub_{turn}"
        usage = {
            "input_tokens": 1,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens": 1,
            "output_tokens_details": {"reasoning_tokens": 0},
            "total_tokens": 2,
        }
        events = [
            {"type": "response.created", "response": {"id": response_id}},
            {"type": "response.output_item.done", "output_index": 0, "item": item},
            {"type": "response.completed", "response": {"id": response_id, "usage": usage}},
        ]
        encoded = "".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events).encode()
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.send_header("Content-Length", str(len(encoded)))
        handler.end_headers()
        handler.wfile.write(encoded)
