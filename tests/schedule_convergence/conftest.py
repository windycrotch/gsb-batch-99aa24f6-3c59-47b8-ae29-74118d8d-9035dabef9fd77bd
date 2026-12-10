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

"""Fixtures for the schedule-convergence acceptance tests.

Every test runs against the in-process simulated DolphinScheduler
(:mod:`dolphin_mcp_pilot.sim`) through the real urllib HTTP client. No real
DS instance, network egress or external credential is involved.
"""

from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(
    0,
    os.path.dirname(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    ),
)

from dolphin_mcp_pilot import auth, config  # noqa: E402
from dolphin_mcp_pilot.sim import MockDSServer  # noqa: E402


class DummyMCP:
    """Minimal stand-in for MCPServer that collects @mcp.tool() functions."""

    def __init__(self) -> None:
        self.tools: dict[str, object] = {}

    def tool(self):  # noqa: D401 - mirrors the real decorator factory
        def decorator(func):
            self.tools[func.__name__] = func
            return func

        return decorator


@pytest.fixture(scope="session")
def mock_server() -> MockDSServer:
    server = MockDSServer()
    server.start()
    yield server
    server.stop()


@pytest.fixture()
def ds_env(mock_server: MockDSServer, monkeypatch: pytest.MonkeyPatch):
    """Point the whole client stack at the mock, with clean state per test."""
    mock_server.backend.reset()
    auth.clear_cache()

    monkeypatch.setattr(config, "DS_API_BASE", mock_server.url)
    monkeypatch.setattr(config, "DS_USER", "admin")
    monkeypatch.setattr(config, "DS_PASSWORD", "mock-pass")
    monkeypatch.setattr(config, "DS_TOKEN", "")
    monkeypatch.setenv("DS_URL", mock_server.url)
    monkeypatch.setenv("DS_USER", "admin")
    monkeypatch.setenv("DS_PASSWORD", "mock-pass")
    # Keep retry backoffs tiny so failure-path tests stay fast but remain real.
    monkeypatch.setenv("DS_RESCHEDULE_BACKOFF", "0.01")
    monkeypatch.setenv("DS_RESCHEDULE_ONLINE_ATTEMPTS", "2")
    monkeypatch.setenv("DS_IDEMPOTENT_ATTEMPTS", "2")
    yield mock_server


@pytest.fixture()
def schedule_tools(ds_env: MockDSServer):
    """Registered schedule MCP tools bound to the mock backend."""
    from dolphin_mcp_pilot.tools.schedule import register_schedule_tools

    mcp = DummyMCP()
    register_schedule_tools(mcp)
    return mcp.tools


@pytest.fixture()
def workflow_tools(ds_env: MockDSServer):
    """Registered workflow MCP tools bound to the mock backend."""
    from dolphin_mcp_pilot.tools.workflow import register_workflow_tools

    mcp = DummyMCP()
    register_workflow_tools(mcp)
    return mcp.tools
