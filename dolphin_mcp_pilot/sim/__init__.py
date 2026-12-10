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

"""Local, deterministic DolphinScheduler simulator.

This package provides a self-contained, in-process mock of the subset of the
DolphinScheduler REST API that schedule/workflow lifecycle tools depend on.
It requires no external service or credentials and is used by the
schedule-convergence acceptance tests.

Semantics intentionally mirror real DS behaviour:

* a schedule can only be modified (PUT) while it is OFFLINE;
* taking a workflow OFFLINE cascades every associated schedule to OFFLINE;
* a schedule can only go ONLINE while its workflow is ONLINE;
* every response uses the DS envelope ``{"code": 0, "data": ...}``.

Fault injection and an audit trail make failure/recovery scenarios
reproducible without flaky timing assumptions.
"""

from .backend import FaultRule, MockDSBackend
from .server import MockDSServer, start_mock_server

__all__ = [
    "FaultRule",
    "MockDSBackend",
    "MockDSServer",
    "start_mock_server",
]
