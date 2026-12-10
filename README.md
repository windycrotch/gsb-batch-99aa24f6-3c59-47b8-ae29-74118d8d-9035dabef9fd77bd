# Prometheus Node Exporter

NOTE: THIS PROJECT IS DEPRECATED AND IN MAINTENANCE MODE!

Since quite a while now the Linux kernel does export conntrack stats via the
procfs and also Prometheus Node Exporter exports them if available.

This Exporter will emit an log line at start up if the procfs makes the stats
available.

I will keep updating the container images to fix security bugs (or rather: to
make security scanners happy,) but you should probably migrate to the
prometheus node exporter.  If you miss a conntrack related metric in the node
exporter, chances are that the prometheus folks do export it already, but chose
a funny name, e.g. conntrack_max -> conntrack_entries_limit.

# Conntrack Statistics Exporter

## Reliability and concurrency guarantees

Each `/metrics` request is an independent, reproducible observation:

- **Per-scrape state.** Metrics and `scrape_error` counters are allocated fresh
  per request. Concurrent scrapes share no mutable state, so counters only ever
  reflect events from the scrape that returned them, and netns labels cannot
  leak between requests. Every netns/cause combination is pre-initialized to
  zero and the exposition is rendered in a deterministic sorted order, so the
  same input always yields byte-identical output.
- **Per-netns failure isolation.** Namespaces are gathered concurrently; a
  failure or timeout in one netns only increments that netns's
  `scrape_error` series while every other netns still renders its samples, and
  the HTTP status stays 200.
- **Bounded concurrency.** `-max-concurrent-scrapes` (default 16) caps how
  many scrapes run the conntrack tool at once, keeping tail latency and the
  number of live child processes flat during a scraping storm. Set it to `0`
  to disable the limit.
- **Deterministic cancellation.** A client disconnect cancels the in-flight
  tool process, and a wedged tool is force-reaped via `exec.Cmd.WaitDelay`, so
  no process or goroutine outlives a scrape and memory does not grow with
  scrape count.
- **Graceful shutdown.** On SIGTERM the server stops accepting new connections
  and lets in-flight scrapes finish within `-timeout-shutdown`. Once the budget
  elapses, remaining scrapes are canceled and their resources released before
  the process exits with the conventional `128 + signal` code.

The exporter has no third-party Go dependencies and only needs the
`conntrack` binary on `PATH`. A Go-based local mock of that binary lives under
`exporter/internal/mocktool/mockconntrack` for tests; it requires no kernel
conntrack support or network access.

## Flags

| Flag | Default | Purpose |
| --- | --- | --- |
| `-addr` | `:9371` | TCP listen address |
| `-path` | `/metrics` | metrics endpoint path |
| `-prefix` | `conntrack_stats` | metric name prefix |
| `-netns` | _(empty)_ | comma-separated named network namespaces |
| `-timeout-gathering` | `5s` | per-scrape tool timeout |
| `-timeout-http` | `10s` | HTTP read/write timeouts |
| `-timeout-shutdown` | `3s` | graceful-shutdown budget after SIGTERM |
| `-max-concurrent-scrapes` | `16` | concurrent tool-gathering cap (`0` = off) |
| `-fix-metric-names` | `false` | emit `_total`/`_current` metric suffixes |
| `-quiet` | `false` | suppress logging |

Motivation for this exporter was to survey `insert_failed` statistics due to a
race condition in the Linux ipfilter conntrack kernel code. This is a subtle
bug that in some circumstances escalates in high workload scenarios in
Kubernetes clusters and causes drop of initial packets of NATted connections
(both UDP, TCP.) The `insert_failed` statistic correlates with dropped
connections due to this bug.

# Helm Chart

See [Prometheus Community Charts](https://github.com/prometheus-community/helm-charts/tree/main/charts/prometheus-conntrack-stats-exporter).
Kudos to @monotek!

## Further information about the conntrack race bug and its effect on Kubernetes

* https://blog.quentin-machu.fr/2018/06/24/5-15s-dns-lookups-on-kubernetes/
* https://tech.xing.com/a-reason-for-unexplained-connection-timeouts-on-kubernetes-docker-abd041cf7e02
* https://www.weave.works/blog/racy-conntrack-and-dns-lookup-timeouts
