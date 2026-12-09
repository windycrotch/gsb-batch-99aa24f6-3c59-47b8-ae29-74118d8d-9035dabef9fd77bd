# PgGate: A High-Performance PostgreSQL Proxy

<p align="center">
  <img src="docs/logo.png" alt="PgGate Logo" width="300">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Language-Go-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Language">
  <img src="https://img.shields.io/badge/Database-PostgreSQL-336791?style=flat-square&logo=postgresql&logoColor=white" alt="Database">
  <img src="https://img.shields.io/badge/License-MIT-green?style=flat-square" alt="License">
</p>

---

## Technical Overview

PgGate is a specialized, protocol-aware TCP proxy designed specifically for PostgreSQL database clusters. It serves as an intermediary layer between application services and database nodes, providing intelligent traffic orchestration, connection management, and session state preservation.

Unlike general-purpose load balancers, PgGate operates with a deep understanding of the PostgreSQL wire protocol. This allows it to perform real-time query inspection and implement sophisticated routing strategies, such as read/write splitting, while ensuring semantic consistency for the connecting client.

## Core Capabilities

- **Intelligent Query Dispatch**: Automatically routes write operations (INSERT, UPDATE, DELETE) and DDL to the primary node, while dispatching read-only queries (SELECT) to available replicas.
- **Advanced Connection Pooling**: Implements efficient connection management for both primary and replica nodes, reducing overhead and improving backend resource utilization.
- **Extended Protocol Compliance**: Provides comprehensive support for both Simple and Extended Query protocols, enabling compatibility with prepared statements and advanced ORM features.
- **Session State Persistence**: Automatically detects session-modifying commands (e.g., SET, RESET) and pins the client session to the primary node to prevent state divergence or inconsistent behavior across replicas.
- **Integrated Observability**: Exposes a Prometheus-compatible metrics endpoint for real-time monitoring of connection rates, query latency, and node health.
- **Dynamic Configuration**: Supports zero-downtime configuration reloads via the SIGHUP signal, allowing for operational adjustments without disrupting active client sessions.
- **Fault Tolerance**: Implements configurable retry logic for transient backend connection failures, enhancing the overall reliability of the database access layer.

## System Architecture

The PgGate architecture is modular and highly concurrent, leveraging Go's efficient threading model:

- **Listener Layer**: Manages incoming TCP traffic, handles connection limiting, and manages the initial handshake process.
- **Session Manager**: The central component responsible for protocol parsing, message routing, and maintaining the lifecycle of individual client connections.
- **Routing Engine**: Employs an extensible heuristic parser to analyze SQL statements and determine the optimal backend destination.
- **Pool Management**: Orchestrates multiple connection pools across the cluster, implementing load balancing and health checks for replica nodes.

## System Workflow

The following diagram illustrates the lifecycle of a client connection and the decision-making process within PgGate:

<p align="center">
  <img src="docs/system.png" alt="PgGate System Workflow" width="700">
</p>

1.  **Connection Establishment**: The client initiates a TCP connection to the PgGate Listener.
2.  **Protocol Handshake**: PgGate handles the initial Postgres handshake, including SSL negotiation and StartupMessage processing.
3.  **Authentication Proxying**: The proxy facilitates the authentication exchange between the client and the primary Postgres node.
4.  **Message Inspection**: Once authenticated, PgGate enters a loop to intercept frontend messages (Simple or Extended).
5.  **Routing Decision**:
    -   If a message contains a query, the **Router** analyzes the SQL command.
    -   State-modifying commands or queries within an open transaction are pinned to the **Primary**.
    -   Non-transactional read-only queries are dispatched to a **Replica**.
6.  **Backend Execution**: PgGate acquires a connection from the appropriate pool, forwards the message, and streams the backend response back to the client.
7.  **Resource Return**: Upon session termination or transaction completion (for replicas), backend connections are returned to the pool for reuse.

## PostgreSQL Wire Protocol Implementation

PgGate implements the PostgreSQL Frontend/Backend Protocol (Version 3.0) with a focus on transparency and performance.

### Handshake and Security
The proxy intercepts the initial connection request and manages the `SSLRequest` negotiation. It transparently proxies the authentication exchange between the client and the primary backend, supporting standard password-based authentication mechanisms (Cleartext, MD5, and SCRAM) without direct credential management.

### Simple Query Processing
For Simple Query ('Q') messages, the proxy:
1.  Parses the SQL command.
2.  Consults the Routing Engine to identify the appropriate backend (Primary or Replica).
3.  Acquires a connection from the corresponding pool.
4.  Forwards the message and streams the results back to the client.

### Extended Query Workflow
PgGate provides robust handling for the multi-message Extended Query protocol:
- **Parse**: The query is extracted from the 'P' message to determine the routing destination. This destination is then locked for the remainder of the extended protocol sequence.
- **Bind, Describe, and Execute**: These messages are strictly forwarded to the backend connection established during the Parse phase to maintain internal statement state.
- **Sync and Flush**: The proxy facilitates the completion of the execution sequence and manages the return of the result set to the client.

### Transaction and State Management
Semantic correctness is maintained through precise state tracking:
- **Transaction Blocks**: Detection of `BEGIN` blocks ensures that all subsequent operations within the transaction are atomically routed to the primary node.
- **Session Variables**: Detection of session-modifying commands (e.g., `SET search_path`) triggers "session pinning," where the client is pinned to the primary node for the lifetime of the session to ensure global state consistency.

## Monitoring and Observability

PgGate exposes a monitoring endpoint (default port 8080) providing standard metrics:
- Active and total client connections.
- Query distribution metrics (Primary vs. Replica routing decisions).
- **`pggate_backend_queries_total{role,address}`** — queries actually dispatched to each backend (ground truth for read/write splitting and failover).
- **`pggate_backend_healthy{role,address}`** — 1/0 routable-set state, updated immediately on request failures and by the fast background probe.
- Error rates and backend health statistics.

HTTP endpoints:
- `/metrics` — Prometheus exposition.
- `/healthz` — liveness (`ok`); the proxy process is serving.
- `/readyz` — readiness JSON `{"ready":..., "backends":[{role,address,healthy}]}`; returns 200 when the proxy and the **primary** are usable (writes/auth depend on it); a replica outage is reported truthfully in the body and metrics while reads fail over to other replicas or the primary.
- `/backends` — raw per-backend health JSON.

## Connection Lifecycle and Failover Semantics

PgGate multiplexes client sessions onto a bounded backend pool while preserving
protocol correctness:

- A backend connection is returned to the pool **only** after a protocol cycle
  has fully drained to `ReadyForQuery` (simple query) or after an extended
  `Sync` cycle completes.
- After `COMMIT`/`ROLLBACK` the transaction pin is cleared and the primary
  connection is returned immediately, so the following read-only query is routed
  to a replica.
- `SET` (durable) pins the session to the primary until `RESET`/`RESET ALL`;
  `SET LOCAL` is scoped to the transaction. While pinned, the primary connection
  stays checked out by the session and is never handed to another session.
- Any connection that hits a transport/protocol error, or is still mid-cycle
  when the client session ends, is **discarded (closed)**, never pooled. The
  pool also drains idle connections on every health transition. This guarantees
  an unfinished protocol cycle can never be reused by another session.
- Read-only queries are transparently retried on another healthy replica (or the
  primary) when the backend fails before any response bytes are streamed.
- Replica health converges fast: the background probe runs every
  `pool.health_check_interval` (default `1s`, probe timeout
  `pool.health_check_timeout`, default `1s`) and probes all backends
  concurrently; the first request failure against a replica also marks it
  unhealthy immediately. Recovery is detected by the same probe and traffic
  resumes automatically.

## Reproducible Acceptance Load Test

The repository ships a dependency-free (standard library + the in-repo mock
PostgreSQL package) acceptance harness under `harness/loadtest` and reusable
in-process integration tests under `internal/proxy` and `internal/pool`.

One command runs the full acceptance scenario against the **real `pggate`
binary** (the harness builds it, starts mock primary + replicas in-process, and
orchestrates the load and failure injection):

```bash
make acceptance            # or: bash scripts/acceptance.sh
# scale overrides:
CLIENTS=200 ITERS=500 REPLICAS=1 bash scripts/acceptance.sh
```

The scenario asserts, matching the task acceptance criteria:

1. 200 concurrent clients × 500 rounds of `BEGIN / write / COMMIT / SELECT`;
   ≥ 90% of `SELECT`s land on replicas (counted at the mock backends, not at
   routing decisions); aggregate request P95 ≤ 200ms and P99 ≤ 500ms.
2. After load ends, checked-out pool connections return to zero and
   established backend connections settle within `primary_size +
   replicas*replica_size` within 5s (no leak).
3. Killing one replica removes it from the routable set within 3s; the read
   flood fails over with no post-convergence errors and no further dispatches
   to the killed address.
4. Reviving the replica restores the health gauge and traffic within 10s.
5. `SET` pins reads to the primary; `RESET` returns reads to the replica; every
   transaction block's statements share one backend connection.

The fast CI-grade tests (also run with `-race` in CI):

```bash
go test ./... -count=1
go test ./internal/proxy/ ./internal/pool/ -count=1
```

For manual topology testing, the harness can also act as a mock backend or load
generator against an externally launched PgGate:

```bash
go run ./harness/loadtest mock -addr 127.0.0.1:5434 -name replica -ctl 127.0.0.1:18434
go run ./harness/loadtest load -proxy 127.0.0.1:5432 -clients 200 -iters 500
# control the mock: curl -X POST http://127.0.0.1:18434/kill ; /revive ; GET /stats
```

---

*PgGate: Reliable, protocol-aware database orchestration.*
