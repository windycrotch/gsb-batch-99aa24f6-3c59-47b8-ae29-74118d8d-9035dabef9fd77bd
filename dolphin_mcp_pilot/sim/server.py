#!/usr/bin/env python3
# Copyright 2026 iFLYTEK CO., LTD.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""HTTP transport for :class:`MockDSBackend`.

A threaded, in-process ``http.server`` exposing DS-shaped routes plus a small
``/__mock__/*`` control surface used by tests to inject faults, reset state
and read the audit log. The server binds to an ephemeral localhost port, so
the whole stack runs offline with no credentials.
"""

from __future__ import annotations

import json
import re
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .backend import (
    CODE_OK,
    MockDSError,
    MockDSBackend,
    parse_qs,
)

_RELEASE_RE = re.compile(
    r"^/projects/\d+/process-definition/(\d+)/release$"
)
_SCHEDULE_ITEM_RE = re.compile(r"^/projects/\d+/schedules/(\d+)/(online|offline)$")
_SCHEDULE_PUT_RE = re.compile(r"^/projects/\d+/schedules/(\d+)$")


class MockDSServer:
    """Owns a backend + HTTP server, with lifecycle/control helpers."""

    def __init__(self, backend: MockDSBackend | None = None) -> None:
        self.backend = backend or MockDSBackend()
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------- lifecycle
    def start(self) -> str:
        backend = self.backend

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: Any) -> None:  # silence stderr
                pass

            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                body = json.dumps(payload).encode("utf-8")
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionAbortedError,
                        ConnectionResetError):
                    # Client timed out and hung up first — normal in timeout tests.
                    pass

            def _ok(self, data: Any) -> None:
                self._send_json(200, {"code": CODE_OK, "msg": "success",
                                      "data": data})

            def _read_form(self) -> dict[str, str]:
                length = int(self.headers.get("Content-Length", "0") or 0)
                raw = self.rfile.read(length).decode("utf-8") if length else ""
                return {k: v[0] for k, v in
                        urllib.parse.parse_qs(raw).items()}

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length", "0") or 0)
                raw = self.rfile.read(length).decode("utf-8") if length else ""
                return json.loads(raw) if raw else {}

            def _handle(self, method: str) -> None:
                parsed = urllib.parse.urlparse(self.path)
                # The DS client keeps the deployment context path (e.g.
                # ".../dolphinscheduler") in the base URL; strip it so routes
                # are matched against the API-relative path.
                path = parsed.path
                if path.startswith("/dolphinscheduler"):
                    path = path[len("/dolphinscheduler"):] or "/"
                query = parse_qs(parsed.query)
                try:
                    self._route(method, path, query)
                except MockDSError as exc:
                    self._send_json(exc.status, exc.payload)
                except Exception as exc:  # pragma: no cover - defensive
                    self._send_json(
                        500,
                        {"code": 10000, "msg": f"mock bug: {exc!r}",
                         "data": None},
                    )

            def _route(self, method: str, path: str,
                       query: dict[str, str]) -> None:
                # ----- test control surface -----
                if path.startswith("/__mock__/"):
                    self._control(method, path)
                    return

                if method == "POST" and path == "/login":
                    backend.login()
                    self._ok({"sessionId": "mock-session"})
                    return

                if method == "GET" and path == "/projects/list":
                    self._ok(backend.list_projects())
                    return

                m = _RELEASE_RE.match(path)
                if method == "POST" and m:
                    form = self._read_form()
                    wf = backend.release_workflow(
                        int(m.group(1)), form.get("releaseState", "ONLINE")
                    )
                    self._ok(wf)
                    return

                if method == "GET" and path.endswith("/schedules"):
                    pdc = int(query.get("processDefinitionCode", "0") or 0)
                    items = backend.list_schedules(pdc or None)
                    # DS paginated envelope
                    self._ok(
                        {
                            "totalList": items,
                            "total": len(items),
                            "pageNo": int(query.get("pageNo", "1") or 1),
                            "pageSize": int(query.get("pageSize", "10") or 10),
                        }
                    )
                    return

                if (
                    method == "GET"
                    and re.match(r"^/projects/\d+/process-definition$", path)
                ):
                    workflows = [
                        dict(wf) for wf in backend.workflows.values()
                    ]
                    self._ok(
                        {
                            "totalList": workflows,
                            "total": len(workflows),
                            "pageNo": int(query.get("pageNo", "1") or 1),
                            "pageSize": int(query.get("pageSize", "10") or 10),
                        }
                    )
                    return

                if method == "POST" and path.endswith("/schedules"):
                    form = self._read_form()
                    record = backend.create_schedule(
                        int(form["processDefinitionCode"]), form["schedule"]
                    )
                    self._ok(record)
                    return

                m = _SCHEDULE_PUT_RE.match(path)
                if method == "PUT" and m:
                    form = self._read_form()
                    record = backend.update_schedule(
                        int(m.group(1)), form["schedule"]
                    )
                    self._ok(record)
                    return

                m = _SCHEDULE_ITEM_RE.match(path)
                if method == "POST" and m:
                    sid, action = int(m.group(1)), m.group(2)
                    if action == "online":
                        record = backend.online_schedule(sid)
                    else:
                        record = backend.offline_schedule(sid)
                    self._ok(record)
                    return

                self._send_json(
                    404,
                    {"code": 10002, "msg": f"mock: no route {method} {path}",
                     "data": None},
                )

            def _control(self, method: str, path: str) -> None:
                if method == "POST" and path == "/__mock__/reset":
                    backend.reset()
                    self._ok({"reset": True})
                    return
                if method == "POST" and path == "/__mock__/faults":
                    body = self._read_json()
                    rules = body if isinstance(body, list) else [body]
                    from .backend import FaultRule

                    for rule in rules:
                        backend.add_fault(FaultRule(**rule))
                    self._ok({"faults": len(backend.faults)})
                    return
                if method == "POST" and path == "/__mock__/clear-faults":
                    backend.clear_faults()
                    self._ok({"cleared": True})
                    return
                if method == "GET" and path == "/__mock__/audit":
                    self._ok(
                        [
                            {"seq": e.seq, "operation": e.operation,
                             "detail": e.detail}
                            for e in backend.audit
                        ]
                    )
                    return
                if method == "GET" and path == "/__mock__/state":
                    self._ok(
                        {
                            "workflows": backend.workflows,
                            "schedules": backend.schedules,
                        }
                    )
                    return
                self._send_json(
                    404, {"code": 10002, "msg": "unknown mock control",
                          "data": None}
                )

            def do_GET(self) -> None:  # noqa: N802
                self._handle("GET")

            def do_POST(self) -> None:  # noqa: N802
                self._handle("POST")

            def do_PUT(self) -> None:  # noqa: N802
                self._handle("PUT")

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, name="mock-ds", daemon=True
        )
        self._thread.start()
        host, port = self._httpd.server_address[:2]
        return f"http://{host}:{port}/dolphinscheduler"

    def stop(self) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
            self._httpd = None

    @property
    def url(self) -> str:
        if self._httpd is None:
            raise RuntimeError("mock server not started")
        host, port = self._httpd.server_address[:2]
        return f"http://{host}:{port}/dolphinscheduler"

    # ------------------------------------------------------------ test sugar
    def inject_fault(self, **rule: Any) -> None:
        from .backend import FaultRule

        self.backend.add_fault(FaultRule(**rule))

    def audit_operations(self) -> list[str]:
        return self.backend.audit_operations()


def start_mock_server() -> MockDSServer:
    """Create, start and return a ready-to-use mock server."""
    server = MockDSServer()
    server.start()
    return server
