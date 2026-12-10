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

package internal

import (
	"fmt"
	"slices"
	"strconv"
	"sync"
)

type Err struct {
	op  op
	err error
}

// ScrapeErrors collects the error counters of a single scrape.  A new instance
// is created for every HTTP request, so counters can never leak into or get
// incremented by a concurrent scrape: every response only ever reports the
// events that happened while that request was being served.  All netns/cause
// combinations are pre-initialized with zero, which keeps the set of emitted
// series stable and reproducible across scrapes.
type ScrapeErrors struct {
	mu sync.Mutex

	counts map[string]map[op]uint64
}

// Count increments the counter for netns/op and returns a typed Err describing
// the event.  It is safe to call concurrently; each scrape owns its own
// ScrapeErrors instance.
func (s *ScrapeErrors) Count(netns string, op op, err error) Err {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.init(netns, op)

	s.counts[netns][op]++

	return Err{
		op:  op,
		err: err,
	}
}

// Samples returns all pre-initialized counter samples, including the ones that
// stayed at zero.  The output order is fully deterministic: the samples are
// sorted by labels and value, so identical scrape outcomes always render the
// same response bytes.
func (s *ScrapeErrors) Samples() Samples {
	s.mu.Lock()
	defer s.mu.Unlock()

	samples := make(Samples, 0, len(s.counts)*len(allOps))

	for netnsName, causes := range s.counts {
		for cause, count := range causes {
			samples = append(
				samples,
				Sample{
					Labels: Labels{
						Label{
							Key:   "netns",
							Value: netnsName,
						},
						Label{
							Key:   "cause",
							Value: string(cause),
						},
					},
					Value: strconv.FormatUint(count, 10),
				},
			)
		}
	}

	slices.SortFunc(samples, SamplesCmp)

	return samples
}

func (s *ScrapeErrors) init(netnsName string, cause op) {
	if s.counts[netnsName] == nil {
		s.counts[netnsName] = make(map[op]uint64)
	}

	if _, ok := s.counts[netnsName][cause]; !ok {
		s.counts[netnsName][cause] = 0
	}
}

// NewScrapeErrors creates a per-scrape counter set with every netns/cause
// combination pre-initialized to zero.
func NewScrapeErrors(netnsList []string) *ScrapeErrors {
	s := &ScrapeErrors{
		counts: make(map[string]map[op]uint64, len(netnsList)),
	}

	for _, ns := range netnsList {
		for _, cause := range allOps {
			s.init(ns, cause)
		}
	}

	return s
}

type op string

const (
	OpNetnsRestore op = "netns_restore"
	OpNetnsEnter   op = "netns_enter"
	OpNetnsCleanup op = "netns_cleanup"
	OpNetnsPrepare op = "netns_prepare"

	OpExecTool          op = "tool_exec"
	OpToolOutputNoMatch op = "tool_output_no_match"
	OpTimeout           op = "timeout"
	OpClientGone        op = "client_gone"
)

// allOps is the fixed cause vocabulary, in a defined order.  Pre-initializing
// every scrape with the full set makes the emitted series independent of which
// errors actually occur.
var allOps = []op{
	OpNetnsRestore,
	OpNetnsEnter,
	OpNetnsCleanup,
	OpNetnsPrepare,
	OpExecTool,
	OpToolOutputNoMatch,
	OpTimeout,
	OpClientGone,
}

func (e Err) Error() string { return fmt.Sprintf("op(%s): %v", e.op, e.err) }
func (e Err) Unwrap() error { return e.err }
