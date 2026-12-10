package warnlist

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/coredns/coredns/plugin/pkg/dnstest"
	"github.com/coredns/coredns/plugin/test"
	"github.com/miekg/dns"
)

// awBenchListSize is the acceptance scale used by the benchmarks.
const awBenchListSize = 50000

// awBuildBenchList builds a 50k-entry subdomain-matching suffix index.
func awBuildBenchList(b *testing.B) *snapshot {
	b.Helper()
	list := NewSuffixMapWarnlist()
	for i := 0; i < awBenchListSize; i++ {
		list.Add(fmt.Sprintf("host-%d.example.org.", i))
	}
	if err := list.Close(); err != nil {
		b.Fatalf("close warnlist: %v", err)
	}
	return &snapshot{warnlist: list, size: list.Len()}
}

// BenchmarkServeDNS exercises the full query path (snapshot lookup, duration
// summary, size gauge and the next handler) at the 50k-entry scale. Each
// parallel goroutine owns its message and recorder so the benchmark is
// race-clean under `go test -race -bench`.
//
// The queried name is absent from the list on purpose: hit queries additionally
// take the counter and synchronous warning-log path, which is covered by the
// functional tests; the benchmark measures the lookup hot path under concurrency.
func BenchmarkServeDNS(b *testing.B) {
	initial := awBuildBenchList(b)

	wp := newWarnlistPlugin(PluginOptions{MatchSubdomains: true}, initial, nil)
	wp.Next = test.ErrorHandler()
	wp.start()
	defer wp.Shutdown()

	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		r := new(dns.Msg)
		r.SetQuestion("definitely-not-listed.example.org.", dns.TypeA)
		rec := dnstest.NewRecorder(&test.ResponseWriter{})
		for pb.Next() {
			if _, err := wp.ServeDNS(ctx, rec, r); err != nil {
				b.Errorf("ServeDNS: %v", err)
				return
			}
		}
	})
}

// BenchmarkRebuild times a full refresh including parsing the 50k-line source
// and constructing the radix backend.
func BenchmarkRebuild(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "domains.txt")

	f, err := os.Create(path)
	if err != nil {
		b.Fatalf("create source: %v", err)
	}
	for i := 0; i < awBenchListSize; i++ {
		if _, err := fmt.Fprintf(f, "host-%d.example.org.\n", i); err != nil {
			b.Fatalf("write source: %v", err)
		}
	}
	if err := f.Close(); err != nil {
		b.Fatalf("close source: %v", err)
	}

	opts := PluginOptions{
		DomainSource:     path,
		DomainSourceType: DomainSourceTypeFile,
		FileFormat:       DomainFileFormatTextList,
		MatchSubdomains:  true,
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap, err := buildCacheFromSource(ctx, opts)
		if err != nil {
			b.Fatalf("build: %v", err)
		}
		if snap.size != awBenchListSize {
			b.Fatalf("built %d entries, want %d", snap.size, awBenchListSize)
		}
	}
}
