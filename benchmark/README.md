# Bancho session-management benchmarks

Reproducible local tests for the online-session semantics and the
performance acceptance criteria of this service.

## What is covered

**Correctness** (`session_tests.py`) — runs the real server code
(HTTP osu! endpoint, TCP IRC endpoint, `Players` collection, client
login/logout logic) against in-memory stubs for Postgres/Redis/GeoIP:

1. A new osu! login replaces the old session: the old session is closed
   explicitly, is no longer counted, and the account stays online.
2. Many concurrent logins of the same account converge to exactly one
   active session, with no leftover sessions.
3. osu! + IRC sessions of one account: closing one protocol keeps the
   account online & visible; only the last session going away clears the
   online status and updates the user count.
4. Concurrent cleanup (client quit vs. heartbeat timeout) runs exactly
   once: no double-decremented user counts, no leftover sessions.

**Performance** (`load_test.py`) — starts the server as a subprocess
(`server.py`) and drives it over real HTTP, so client and server do not
share a GIL:

1. Login latency: from the login request being sent until the session can
   send/receive messages (login reply + `cho-token` received), under 200
   concurrent logins. **Acceptance: P95 ≤ 300 ms** (median over the
   rounds, so that transient load from other processes on the machine
   does not decide the result; every round is printed).
2. Offline convergence: from the last session disconnecting (real
   `OsuExit` packet) until the online status & user count are updated.
   **Acceptance: ≤ 2 s** (every round must pass).

## Setup

```sh
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt   # use psycopg[binary] on Windows
# the app/common submodule is required:
git clone https://github.com/osuTitanic/common.git app/common   # if the submodule is not checked out
```

## Run

From the repository root:

```sh
# correctness scenarios
.venv/Scripts/python -m benchmark.session_tests

# performance acceptance (200 concurrent logins, 5 rounds)
.venv/Scripts/python -m benchmark.load_test --logins 200 --runs 5
```

Measured on this machine (Windows 11, Python 3.14, shared with other
workloads at ~50% CPU):

```
Run 1: 200 concurrent logins - p50=251.7ms p95=266.5ms p99=267.8ms max=268.9ms
Run 1: disconnect -> offline convergence: 4ms
...
Median p95 over 5 runs: 273.1ms (budget: 300.0ms)
Worst disconnect convergence: 4ms (budget: 2000ms)
All checks passed.
```

On a quiet machine the login P95 measures ~150-290 ms; server-side login
processing itself is ~1-6 ms per request (see the `/timing` control
endpoint), the rest is connection accept/read/write scheduling.

## How it works

- `harness.py` boots the real `app` package and replaces the external
  infrastructure with in-memory fakes: Postgres repositories (patched to
  an in-memory user store), Redis (fake), GeoIP web lookup (stub),
  webhooks/mail (disabled). bcrypt hashes use cost factor 4 so the
  password check itself does not dominate the measurement — what is
  being measured is the server's session/login pipeline, not bcrypt
  tuning (which is a deployment setting).
- `server.py` runs that harness as a standalone process and exposes a
  small control endpoint (`/create_users`, `/counts`, `/queue`,
  `/timing`, `/reset`) used by the load driver.
- `load_test.py` measures per-login latency from the moment the login
  request is sent until the login reply (with a usable `cho-token`) is
  received, across 200 fully concurrent logins (one persistent
  connection per simulated client, via a minimal raw-socket HTTP client
  to keep driver overhead negligible), and the time from the last
  disconnect until the online counters and status cache read zero.

## Server changes motivated by the benchmarks

- **Listen backlog** (`main.py`, `BANCHO_LISTEN_BACKLOG`, default 1024):
  with the framework default of 50, a burst of 200 simultaneous
  connections overflows the accept queue and clients observe ~1 s SYN
  retransmits, which alone blows the 300 ms budget.
- **Batched accepts on Windows** (`main.py`): twisted accepts only one
  connection per event-loop iteration on Windows, so 200 concurrent
  logins needed 200 event-loop iterations (~1 s tail) just to be
  accepted. The limit is lifted to match the Linux deployment
  (100/iteration). The benchmark harness applies the same patch.
- **Deferred presence broadcast** (`Players.broadcast_player`): the
  O(online players) presence fan-out no longer blocks the login path.
  Quit broadcasts go through the same ordered queue, so presence/quit
  ordering per player is preserved.
- **Login queue priority** (`LoginManager.login_priority = -1`): when
  the login offload queue is active, queued logins are processed before
  background fan-out instead of after it.
