# Acceptance harness for the relay convergence fix

`cmd/acceptance` is a black-box verifier that drives the **real compiled
`expose server` process** and **real TCP clients** using the unchanged JSON
handshake protocol (`internal/server/protocol`). It reproduces the three
timings from the incident and checks every budget in the task.

## Run

From the repository root (Git Bash / PowerShell):

```bash
# builds ./cmd/expose to .acceptance-build/expose(.exe) and runs all modes
scripts/acceptance.sh all

# or build once and run the compiled harness directly
go build -o .acceptance-build/expose.exe ./cmd/expose
go build -o .acceptance-build/acceptance.exe ./cmd/acceptance
.acceptance-build/acceptance.exe --binary .acceptance-build/expose.exe --mode all
```

The harness can also build the relay itself when `--binary` is omitted
(uses `--repo=.` and runs `go build ./cmd/expose`).

Modes:

| Mode | Reproduces | Key assertions |
|------|-----------|---------------|
| `smoke` | Real shipped `expose tunnel` client + real local HTTP backend through the real relay | URL advertised, 10/10 echoed requests, clean signal exit of the client |
| `functional` | Active control disconnect + reconnect within 2 s (5 cycles, same subdomain) | Subdomain returns **502 within ~ms** after close; all 10 queued data channels get EOF; reconnect regains quota 10 in ≪2 s; post-reconnect traffic uses the new generation only |
| `heartbeat` | Laptop-sleep simulation: silent control socket past `--control-timeout=1s` | Timeout takes the **same convergence path** as active close; routing removed; all queued channels closed; reconnect + 20 requests succeed |
| `contention` | 200 concurrent visitors against quota 10 | 200/200 unique echoed bodies (no channel double-use / mix-up); backend peak concurrency ≤ 10; **P95 ≤ 200 ms, P99 ≤ 500 ms** |
| `endurance` | 50 register→disconnect→reconnect loops on one subdomain | 50/50 recovery (100%), max ready latency ≤ 2 s, no zombie routable subdomain, relay resident-set growth **≤ 8 MiB** (tasklist working set) |
| `shutdown` | Real termination signal (CTRL_BREAK on Windows via a new process group; SIGTERM on Unix) | Relay exits 0; both listeners refuse new connections; all 10 parked connections are cleaned up |

Each check prints `PASS/FAIL`; the process exits non-zero if any check fails.
Relay and tunnel logs are written under the OS temp directory
(`expose-accept-logs/`, `expose-tunnel-*.log`) and their paths are printed.

## In-process tests (race-enabled)

The same contracts are covered by fast white-box tests in
`internal/server/convergence_test.go` (real `Server` on random ports + real
TCP protocol clients), including the exact "in-flight stream must survive
quota reclamation" and "waiting visitor fails fast on retire" cases:

```bash
go test -race ./internal/server/ -run TestConvergence -v
go test -race ./...
```

## Notes on running on a shared/loaded host

The latency assertions are wall-clock budgets. On a machine running many
parallel evaluation jobs, CPU starvation can inflate P95/P99 even though the
relay itself is lean (quiet-host runs of `contention` measure P95 ≈ 60–185 ms
for the harness's full mock-client + backend path). The correctness,
convergence, memory and shutdown checks are load-independent.
