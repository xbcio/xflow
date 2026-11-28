"""Behavioural tests for the generated Python SDK.

These tests are intentionally hand-written: the generator owns xflow_sdk/, and
`make check-sdks` diffs that tree while running this suite.
"""

from __future__ import annotations

import contextlib
import json
import socketserver
import sys
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from xflow_sdk import XFlowClient, XFlowError  # noqa: E402


class _Server(ThreadingHTTPServer):
    """Skip getfqdn(), which can stall for tens of seconds on a laptop."""

    def server_bind(self) -> None:
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = host
        self.server_port = port


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def do_GET(self) -> None:  # noqa: N802
        self._handle()

    def do_HEAD(self) -> None:  # noqa: N802
        self._handle()

    def do_POST(self) -> None:  # noqa: N802
        self._handle()

    def do_PUT(self) -> None:  # noqa: N802
        self._handle()

    def do_PATCH(self) -> None:  # noqa: N802
        self._handle()

    def do_DELETE(self) -> None:  # noqa: N802
        self._handle()

    def _handle(self) -> None:
        length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(length) if length else b""
        record = {
            "method": self.command,
            "path": self.path,
            "headers": dict(self.headers.items()),
            "body": body,
        }
        self.server.requests.append(record)  # type: ignore[attr-defined]
        self.server.responder(self, record)  # type: ignore[attr-defined]

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return


def _header(record: dict, name: str) -> str | None:
    wanted = name.lower()
    for key, value in record["headers"].items():
        if key.lower() == wanted:
            return value
    return None


@contextlib.contextmanager
def serve(responder):
    server = _Server(("127.0.0.1", 0), _Handler)
    server.requests = []  # type: ignore[attr-defined]
    server.responder = responder  # type: ignore[attr-defined]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _json(handler: BaseHTTPRequestHandler, status: int, payload: object, headers=None) -> None:
    data = json.dumps(payload).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(data)))
    for name, value in (headers or {}).items():
        handler.send_header(name, value)
    handler.end_headers()
    handler.wfile.write(data)


def envelope(data: object) -> dict:
    return {
        "success": True,
        "code": "200",
        "message": "",
        "trace_id": "0123456789abcdef0123456789abcdef",
        "data": data,
    }


class ClientTests(unittest.TestCase):
    def test_bearer_auth_and_json_round_trip(self) -> None:
        def responder(handler: BaseHTTPRequestHandler, record: dict) -> None:
            _json(handler, 200, envelope({"subject": "alice", "namespace": "default", "scopes": []}))

        with serve(responder) as server:
            client = XFlowClient(f"http://127.0.0.1:{server.server_port}", token="tok-123")
            result = client.get_current_user()

        self.assertEqual(result["subject"], "alice")
        self.assertEqual(server.requests[0]["method"], "GET")
        self.assertEqual(server.requests[0]["path"], "/v1/current-user")
        self.assertEqual(_header(server.requests[0], "Authorization"), "Bearer tok-123")

    def test_healthz_does_not_require_auth(self) -> None:
        def responder(handler: BaseHTTPRequestHandler, record: dict) -> None:
            _json(handler, 200, {"status": "ok"})

        with serve(responder) as server:
            client = XFlowClient(f"http://127.0.0.1:{server.server_port}", token="tok-123")
            result = client.healthz()

        self.assertEqual(result, {"status": "ok"})
        self.assertIsNone(_header(server.requests[0], "Authorization"))

    def test_query_and_json_body_encoding(self) -> None:
        def responder(handler: BaseHTTPRequestHandler, record: dict) -> None:
            if record["method"] == "GET":
                _json(handler, 200, envelope({"list": [], "total": 0}))
            else:
                _json(handler, 200, envelope({"workflow_id": "wf-1"}))

        with serve(responder) as server:
            client = XFlowClient(f"http://127.0.0.1:{server.server_port}")
            client.list_executions(
                page=2,
                page_size=5,
                status=["success", "failed"],
                q="a b",
            )
            client.register_workflow(
                body={"name": "demo", "nodes": []},
                idempotency_key="key-1",
            )

        query = urllib.parse.urlparse(server.requests[0]["path"])
        self.assertEqual(query.path, "/v1/executions")
        self.assertEqual(
            urllib.parse.parse_qs(query.query),
            {"page": ["2"], "page_size": ["5"], "status": ["success", "failed"], "q": ["a b"]},
        )

        request = server.requests[1]
        self.assertEqual(request["method"], "POST")
        self.assertEqual(request["path"], "/v1/workflows")
        self.assertEqual(_header(request, "Idempotency-Key"), "key-1")
        self.assertEqual(_header(request, "Content-Type"), "application/json")
        self.assertEqual(json.loads(request["body"]), {"name": "demo", "nodes": []})

    def test_path_segment_encoding(self) -> None:
        def responder(handler: BaseHTTPRequestHandler, record: dict) -> None:
            data = b"artifact"
            handler.send_response(200)
            handler.send_header("Content-Type", "application/octet-stream")
            handler.send_header("Content-Length", str(len(data)))
            handler.end_headers()
            handler.wfile.write(data)

        with serve(responder) as server:
            client = XFlowClient(f"http://127.0.0.1:{server.server_port}")
            result = client.get_artifact("sha256:a b/c")

        self.assertEqual(result, b"artifact")
        self.assertEqual(server.requests[0]["path"], "/v1/artifacts/sha256%3Aa%20b%2Fc")

    def test_error_envelope_429(self) -> None:
        def responder(handler: BaseHTTPRequestHandler, record: dict) -> None:
            _json(
                handler,
                429,
                {
                    "error": {
                        "code": "rate_limited",
                        "message": "slow down",
                        "retryable": True,
                        "trace_id": "trace-1",
                        "details": {"bucket": "api"},
                    }
                },
                {"Retry-After": "3"},
            )

        with serve(responder) as server:
            client = XFlowClient(f"http://127.0.0.1:{server.server_port}")
            with self.assertRaises(XFlowError) as raised:
                client.list_workflows()

        error = raised.exception
        self.assertEqual(error.status, 429)
        self.assertEqual(error.code, "rate_limited")
        self.assertEqual(error.message, "slow down")
        self.assertTrue(error.retryable)
        self.assertEqual(error.trace_id, "trace-1")
        self.assertEqual(error.details, {"bucket": "api"})
        self.assertEqual(error.retry_after, 3)
        self.assertIsNone(error.param_issues)

    def test_error_envelope_422_param_issues(self) -> None:
        issues = [
            {
                "node": "pause",
                "path": "/parameters/duration",
                "code": "required",
                "message": "duration is required",
                "severity": "error",
            }
        ]

        def responder(handler: BaseHTTPRequestHandler, record: dict) -> None:
            _json(
                handler,
                422,
                {
                    "success": False,
                    "code": "workflow_param_invalid",
                    "message": "invalid parameters",
                    "trace_id": "trace-2",
                    "data": {"param_issues": issues},
                },
            )

        with serve(responder) as server:
            client = XFlowClient(f"http://127.0.0.1:{server.server_port}")
            with self.assertRaises(XFlowError) as raised:
                client.register_workflow(body={"name": "demo"})

        error = raised.exception
        self.assertEqual(error.status, 422)
        self.assertEqual(error.code, "workflow_param_invalid")
        self.assertFalse(error.retryable)
        self.assertEqual(error.param_issues, issues)

    def test_sse_streaming_with_last_event_id(self) -> None:
        def responder(handler: BaseHTTPRequestHandler, record: dict) -> None:
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b"id: 1\nevent: node.claimed\ndata: {\"id\":\"1\",\"type\":\"node.claimed\",\"execution_id\":\"e1\"}\n\n"
                b": keepalive\n\n"
                b"id: 2\nevent: execution.status\ndata: {\"id\":\"2\",\"type\":\"execution.status\",\"execution_id\":\"e1\"}\n\n"
            )
            handler.wfile.flush()

        with serve(responder) as server:
            client = XFlowClient(f"http://127.0.0.1:{server.server_port}", token="tok")
            frames = list(client.stream_execution_events("e1", last_event_id="0"))

        self.assertEqual([frame["id"] for frame in frames], ["1", "2"])
        self.assertEqual(frames[1]["type"], "execution.status")
        self.assertEqual(server.requests[0]["path"], "/v1/executions/e1/events")
        self.assertEqual(_header(server.requests[0], "Last-Event-ID"), "0")
        self.assertEqual(_header(server.requests[0], "Authorization"), "Bearer tok")

    def test_stat_artifact_returns_headers(self) -> None:
        def responder(handler: BaseHTTPRequestHandler, record: dict) -> None:
            handler.send_response(200)
            handler.send_header("Content-Type", "application/octet-stream")
            handler.send_header("X-Artifact-Digest", "sha256:abc")
            handler.send_header("Content-Length", "0")
            handler.end_headers()

        with serve(responder) as server:
            client = XFlowClient(f"http://127.0.0.1:{server.server_port}")
            headers = client.stat_artifact("sha256:abc")

        self.assertEqual(server.requests[0]["method"], "HEAD")
        self.assertEqual(headers["X-Artifact-Digest"], "sha256:abc")


if __name__ == "__main__":
    unittest.main()
