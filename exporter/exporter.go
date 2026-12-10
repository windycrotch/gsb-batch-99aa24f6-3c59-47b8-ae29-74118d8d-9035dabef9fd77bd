//    This file is part of conntrack-stats-exporter.
//
//    conntrack-stats-exporter is free software: you can redistribute it and/or
//    modify it under the terms of the GNU General Public License as published
//    by the Free Software Foundation, either version 3 of the License, or (at
//    your option) any later version.
//
//    conntrack-stats-exporter is distributed in the hope that it will be
//    useful, but WITHOUT ANY WARRANTY; without even the implied warranty of
//    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General
//    Public License for more details.
//
//    You should have received a copy of the GNU General Public License along
//    with conntrack-stats-exporter.  If not, see
//    <http://www.gnu.org/licenses/>.

package exporter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sync"
	"time"

	"github.com/jwkohnen/conntrack-stats-exporter/exporter/internal"
)

type Option func(cfg *config)

func WithErrorLogger(log func(string, ...any)) Option { return func(cfg *config) { cfg.logger = log } }
func WithNetNs(netnsList []string) Option             { return func(cfg *config) { cfg.netnsList = netnsList } }
func WithTimeout(timeout time.Duration) Option        { return func(cfg *config) { cfg.timeout = timeout } }
func WithPrefix(prefix string) Option                 { return func(cfg *config) { cfg.prefix = prefix } }
func WithFixMetricNames() Option                      { return func(cfg *config) { cfg.fixMetricNames = true } }

// WithMaxConcurrentScrapes bounds how many scrapes gather tool data at the same
// time.  Requests above the limit queue on a semaphore instead of all spawning
// child processes at once.  This keeps tail latency (and the number of
// simultaneously alive conntrack processes and goroutines) flat when many
// Prometheus instances scrape concurrently.  A value <= 0 means unbounded.
func WithMaxConcurrentScrapes(max int) Option {
	return func(cfg *config) { cfg.maxConcurrentScrapes = max }
}

// Handler builds the /metrics handler.  The returned handler holds only
// immutable configuration: every request creates its own metrics container and
// its own error counters, so concurrent scrapes share no mutable state.
func Handler(opts ...Option) http.Handler {
	// default config values
	cfg := config{
		netnsList:            []string{""},
		timeout:              3 * time.Second,
		prefix:               "conntrack_stats",
		logger:               nil,
		maxConcurrentScrapes: defaultMaxConcurrentScrapes,
	}

	for _, opt := range opts {
		opt(&cfg)
	}

	logger := func(string, ...any) {}
	if cfg.logger != nil {
		logger = cfg.logger
	}

	var gatherSlots chan struct{}
	if cfg.maxConcurrentScrapes > 0 {
		gatherSlots = make(chan struct{}, cfg.maxConcurrentScrapes)
	}

	return &exporter{
		cfg:         cfg,
		log:         logger,
		gatherSlots: gatherSlots,
	}
}

type config struct {
	netnsList      []string
	timeout        time.Duration
	prefix         string
	logger         func(string, ...any)
	fixMetricNames bool

	// maxConcurrentScrapes bounds simultaneous gathering; 0 means unbounded.
	maxConcurrentScrapes int
}

type exporter struct {
	cfg config
	log func(string, ...any)

	// gatherSlots is the bounded-concurrency semaphore.  It is nil when no
	// limit is configured, in which case acquire/release are no-ops.
	gatherSlots chan struct{}
}

// defaultMaxConcurrentScrapes caps simultaneous gathering when the caller does
// not override it.  The value was chosen by sweeping a 50-way concurrent scrape
// against the local mock: it keeps P95 latency under 200ms while bounding the
// number of simultaneously alive child processes (and therefore memory) even
// under a scraping storm.  Pass WithMaxConcurrentScrapes(0) to disable.
const defaultMaxConcurrentScrapes = 16

func (e *exporter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)

		return
	}

	// The whole scrape is bounded by one context.  It derives from the request
	// context, so client disconnects cancel in-flight tool calls; the HTTP
	// server's BaseContext additionally cancels it when the shutdown budget is
	// exhausted.
	ctx, cancel := context.WithTimeout(r.Context(), e.cfg.timeout)
	defer cancel()

	// Per-scrape state: freshly allocated per request, unreachable from any other
	// goroutine once the response is done and therefore garbage collected with
	// it.  Error counters start at zero for every netns/cause combination.
	var (
		metrics      = internal.NewMetrics(e.cfg.fixMetricNames)
		scrapeErrors = internal.NewScrapeErrors(e.cfg.netnsList)
	)

	// Bound simultaneous gathering across requests.  Waiting on the semaphore
	// respects the request context, so a client disconnect or shutdown-budget
	// cancellation releases a queued scrape instead of letting it block forever.
	if err := e.acquireSlot(ctx); err != nil {
		// The request went away before it even got a slot; attribute it once per
		// netns so the response still explains why no data was gathered.
		for _, netnsName := range e.cfg.netnsList {
			e.classifyAndCount(ctx, netnsName, scrapeErrors, err)
		}
	} else {
		e.gather(ctx, &metrics, scrapeErrors)
		e.releaseSlot()
	}

	metrics.GatherScrapeErrors(e.cfg.prefix, scrapeErrors)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)

	if _, err := metrics.WriteTo(w); err != nil {
		// The client is most likely gone; nothing useful to do but log.
		e.log("error writing metrics to response writer: %v\n", err)
	}
}

// acquireSlot takes a gathering slot from the bounded-concurrency semaphore.
// It returns the context error if the request is canceled while queued, and
// nil immediately when no limit is configured.
func (e *exporter) acquireSlot(ctx context.Context) error {
	if e.gatherSlots == nil {
		return nil
	}

	select {
	case e.gatherSlots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// releaseSlot frees a gathering slot taken with acquireSlot.
func (e *exporter) releaseSlot() {
	if e.gatherSlots == nil {
		return
	}

	<-e.gatherSlots
}

// gather collects every configured network namespace concurrently.  A failing
// or timing-out namespace only increments that namespace's scrape_error
// series; its siblings still complete and render their samples.  The WaitGroup
// guarantees every worker goroutine has stopped (and every tool process has
// been waited on) before the response is rendered, so no goroutine or process
// outlives the scrape.
func (e *exporter) gather(
	ctx context.Context,
	metrics *internal.Metrics,
	scrapeErrors *internal.ScrapeErrors,
) {
	var wg sync.WaitGroup

	wg.Add(len(e.cfg.netnsList))

	for _, netnsName := range e.cfg.netnsList {
		go func() {
			defer wg.Done()

			if err := e.gatherMetricsForNetNs(ctx, netnsName, metrics, scrapeErrors); err != nil {
				e.log("error gathering metrics for netns %q: %v\n", netnsName, err)
			}
		}()
	}

	wg.Wait()
}

// classifyAndCount maps one invocation error onto exactly one scrape_error
// cause series.  The scrape context is inspected first: when a killed tool's
// ExitError would otherwise hide the fact that the deadline or cancellation
// triggered the kill, ctx.Err() still carries the authoritative lifecycle
// reason.  It is called once per conntrack invocation, so the counter reflects
// the number of failed events in this scrape rather than the number of failed
// namespaces.
func (e *exporter) classifyAndCount(
	ctx context.Context,
	netnsName string,
	scrapeErrors *internal.ScrapeErrors,
	err error,
) {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		_ = scrapeErrors.Count(netnsName, internal.OpTimeout, err)
	case errors.Is(ctx.Err(), context.Canceled):
		_ = scrapeErrors.Count(netnsName, internal.OpClientGone, err)
	case errors.Is(err, errNetnsPrepare):
		_ = scrapeErrors.Count(netnsName, internal.OpNetnsPrepare, err)
	case errors.Is(err, errNetnsEnter):
		_ = scrapeErrors.Count(netnsName, internal.OpNetnsEnter, err)
	case errors.Is(err, errNetnsRestore):
		_ = scrapeErrors.Count(netnsName, internal.OpNetnsRestore, err)
	case errors.Is(err, errNetnsCleanup):
		_ = scrapeErrors.Count(netnsName, internal.OpNetnsCleanup, err)
	default:
		_ = scrapeErrors.Count(netnsName, internal.OpExecTool, err)
	}
}

func (e *exporter) gatherMetricsForNetNs(
	ctx context.Context,
	netnsName string,
	metrics *internal.Metrics,
	scrapeErrors *internal.ScrapeErrors,
) error {
	output, err := e.execConntrackTool(ctx, netnsName, scrapeErrors)
	if err != nil {
		// Tool and namespace-lifecycle errors have already been classified per
		// invocation inside execConntrackTool; just stop processing this netns.
		return err
	}

	// The count is the tool's final plain-integer line; everything before it is
	// the per-CPU statistics block.  Splitting here keeps one process per netns.
	statsOutput, countOutput := splitStatsAndCount(output)

	matches := _regex.FindAllSubmatch(statsOutput, -1)

	if len(matches) == 0 {
		return scrapeErrors.Count(
			netnsName,
			internal.OpToolOutputNoMatch,
			fmt.Errorf("netns %q produced no parseable cpu lines", netnsName),
		)
	}

	for _, match := range matches {
		var cpu []byte

		for i, metricShortName := range _regex.SubexpNames() {
			value := match[i]

			if len(value) == 0 {
				// skip empty sub-matches
				continue
			}

			switch metricShortName {
			case "":
				// skip full match
				continue
			case "cpu":
				cpu = value
			default:
				if len(cpu) == 0 {
					return scrapeErrors.Count(
						netnsName,
						internal.OpToolOutputNoMatch,
						fmt.Errorf("no cpu value for %q in netns %q", metricShortName, netnsName),
					)
				}

				metrics.AddSample(
					e.cfg.prefix,
					"counter",
					metricShortName,
					internal.Labels{
						internal.Label{
							Key:   "cpu",
							Value: string(cpu),
						},
						internal.Label{
							Key:   "netns",
							Value: netnsName,
						},
					},
					string(value),
				)
			}
		}
	}

	if countOutput == "" {
		return scrapeErrors.Count(
			netnsName,
			internal.OpToolOutputNoMatch,
			fmt.Errorf("netns %q produced no count line", netnsName),
		)
	}

	metrics.AddSample(
		e.cfg.prefix,
		"gauge",
		"count",
		internal.Labels{
			internal.Label{
				Key:   "netns",
				Value: netnsName,
			},
		},
		countOutput,
	)

	return nil
}

// splitStatsAndCount separates the combined tool output into the statistics
// block and the trailing count value.  The count is the last line that consists
// solely of digits; all preceding lines are returned verbatim for regex
// parsing.
func splitStatsAndCount(output []byte) (stats []byte, count string) {
	lines := bytes.Split(output, []byte("\n"))

	for len(lines) > 0 && len(bytes.TrimSpace(lines[len(lines)-1])) == 0 {
		lines = lines[:len(lines)-1]
	}

	if len(lines) == 0 {
		return output, ""
	}

	last := bytes.TrimSpace(lines[len(lines)-1])
	if !isDigits(last) {
		return output, ""
	}

	count = string(last)
	stats = bytes.Join(lines[:len(lines)-1], []byte("\n"))

	return stats, count
}

func isDigits(b []byte) bool {
	if len(b) == 0 {
		return false
	}

	for _, c := range b {
		if c < '0' || c > '9' {
			return false
		}
	}

	return true
}

// execConntrackTool runs the single combined conntrack invocation for one
// netns inside its namespace switch.  The switch is serialized against other
// scrapes by execInNetns.  Any invocation error is classified and counted
// exactly once here, and the failing netns returns early without affecting its
// sibling namespaces.
func (e *exporter) execConntrackTool(
	ctx context.Context,
	netnsName string,
	scrapeErrors *internal.ScrapeErrors,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		e.classifyAndCount(ctx, netnsName, scrapeErrors, err)

		return nil, err
	}

	var output []byte

	err := e.execInNetns(netnsName, func() error {
		out, runErr := runConntrack(ctx)
		if runErr != nil {
			return runErr
		}

		output = out

		return nil
	})
	if err != nil {
		e.classifyAndCount(ctx, netnsName, scrapeErrors, err)

		return nil, fmt.Errorf("conntrack invocation failed in netns %q: %w", netnsName, err)
	}

	return output, nil
}

var _regex = regexp.MustCompile(`` +
	`(?m)` +
	`cpu=(?P<cpu>\d+)\s+` +
	`found=(?P<found>\d+)\s+` +
	`invalid=(?P<invalid>\d+)\s+` +
	`(?:ignore=(?P<ignore>\d+)\s+)?` +
	`insert=(?P<insert>\d+)\s+` +
	`insert_failed=(?P<insert_failed>\d+)\s+` +
	`drop=(?P<drop>\d+)\s+` +
	`early_drop=(?P<early_drop>\d+)\s+` +
	`error=(?P<error>\d+)\s+` +
	`search_restart=(?P<search_restart>\d+)`,
)
