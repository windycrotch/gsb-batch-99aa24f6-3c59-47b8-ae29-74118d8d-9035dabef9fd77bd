# SwiftChat concurrency fixes — local verification kit

This directory contains the **real-client / real-HTTP** verification used to
validate the read-receipt, soft-delete, presence-roster and atomic-send fixes
described in the task. It is intentionally independent of the Go test suite.

## What is verified

| Acceptance | Script | What it does |
| --- | --- | --- |
| A1 | `e2e/scenarios.mjs` (`A1`) | Two real users + rooms; B sends 3 messages, A sends 2; A emits `readMessage`; asserts every non-A live message becomes `readed`, A's own stay `unread`, and B receives the receipt on **both** the canonical `read_message` room event and the legacy `<roomId>` `{action:"read_message"}` envelope; cross-checks Postgres. |
| A2 | `e2e/scenarios.mjs` (`A2`) | Messages are soft-deleted via `deleteMessage`; history returns `message_content:""` with a non-null `deletedAt`; a room read (and an explicit per-message read) must **not** rewrite the deleted rows' `message_read_status`; chat-list masks deleted content too. |
| A3 | `e2e/scenarios.mjs` (`A3`) | One email opens 3 real Socket.IO connections; the monitor sees the email exactly once; closing 2 connections keeps it in the roster; closing the last one removes it and broadcasts the final list. |
| A4/A5 | `e2e/stress-presence.mjs` | 100 registered users / 100 WebSocket connections + a monitor; 200 probe connect/disconnect cycles with P50/P95/max broadcast latency (gate P95 ≤ 200 ms); then 200 churn rounds (close + reconnect across the pool); final monitor roster and **every** worker's latest roster must equal the 101 actual emails (100 workers + monitor), with zero duplicates. |
| A6 | `e2e/scenarios.mjs` (`A6`) | Failure injection through the real stack: invalid `message_type` enum and a nonexistent room both fail the transactional send; asserts zero residue (SQL), `ROOM.last_message_id` still points at the valid baseline message, history/chat-list consistent. |
| A7 | `e2e/scenarios.mjs` (`A7`) | 50 concurrent `sendMessage` acks to one room; asserts 50 distinct ids, history count 50, DB count 50, `ROOM.last_message_id` references one of the 50 existing messages, chat-list agrees, and after a room read all 50 are `readed` in HTTP history and in SQL. |
| A8 | `e2e/scenarios.mjs` (`A8`) | Single-connection baseline: online list, one message read, soft-delete marker/content masking, and removal after disconnect. |

Go-level coverage:

- `socket/adapter/presence_test.go` — race-checked registry dedup/ref-count tests,
  100-email × 200-round concurrent churn, ordered adapter broadcasts with a fake
  gateway, and a `BenchmarkPresenceBroadcastLatency`.
- `service/message_tx_test.go` — Postgres integration tests for the 50-way
  concurrent transaction, rollback/no-residue, and deleted-message read
  exclusion. They skip unless `SWIFTCHAT_TEST_DSN` is set, e.g.
  `SWIFTCHAT_TEST_DSN=postgres://swiftchat:swiftchat@localhost:5439/swiftchat?sslmode=disable go test -race ./service/`.

## One-time setup (Windows / Git Bash + Docker)

```bash
# Postgres 16 with the repo schema (fresh container on host port 5439)
docker run -d --name swiftchat-verify-pg \
  -e POSTGRES_USER=swiftchat -e POSTGRES_PASSWORD=swiftchat -e POSTGRES_DB=swiftchat \
  -p 5439:5432 \
  -v "$PWD/sql/init.sql:/docker-entrypoint-initdb.d/init.sql:ro" \
  postgres:16-alpine

# Redis 7 with a password on host port 6381
docker run -d --name swiftchat-verify-redis -p 6381:6379 \
  redis:7-alpine redis-server --requirepass verify-redis-pw

# Node client dependencies
cd verify/e2e && npm install --registry=https://registry.npmmirror.com   # or default registry
```

The repo-root `.env` (gitignored) points the app at `localhost:5439` and
`localhost:6381` with the matching credentials. `config.LoadEnv` now also loads
`.env` via godotenv so the binary can be started directly from the repo root.

## Run

```bash
# build the fixed server
go build -o verify/bin/swiftchat.exe .          # (use the shared module cache / mirror if needed)

# start it from the repo root on :9000
./verify/bin/swiftchat.exe > verify/server.log 2>&1 &

# in another shell:
cd verify/e2e
node scenarios.mjs                 # one full A1-A8 iteration (exit 0 = all pass)
RUN_TAG=repeat-1 node scenarios.mjs
node stress-presence.mjs           # A4/A5 stress + P95 gate (env: STRESS_N, STRESS_ROUNDS, PROBE_CYCLES)

# repeat the functional suite several times
for i in 1 2 3 4 5; do RUN_TAG="loop-$i" node scenarios.mjs || break; done
```

The harness authenticates through the real `POST /api/v1/auth/signup` flow
(minting the same HS256 JWT the server expects, capturing the Redis-backed
`connect.sid` cookie) and replays that cookie on both REST calls and the
Socket.IO handshake (`extraHeaders.Cookie`). All test data is self-created and
tagged per run; the direct SQL assertions go through
`docker exec swiftchat-verify-pg psql`.

## Notes on the wire protocol

The original web client speaks a room-id-named event with an envelope:
`socket.on(<roomId>, ({action, data}) => ...)` for `new_message`,
`read_message`, `delete_message`, `edit_message`, `updated_message_starred`.
The server keeps that protocol intact and **additionally** emits canonical
room-scoped events (`read_message`, `new_message`, `delete_message`, ...) to
sockets that joined the Socket.IO room via `joinRoom(<roomId>)`, so clients
written straight from the task specification work as well. The global
`onlineUsers` event payload remains a plain sorted, deduplicated `string[]`
of emails.

A `getOnlineUsers` Socket.IO event (emit with `{}` and an ack callback)
returns the authoritative current roster from the server's
`PresenceRegistry`; the stress harness uses it for deterministic final-state
assertions independent of whether every broadcast was observed.
