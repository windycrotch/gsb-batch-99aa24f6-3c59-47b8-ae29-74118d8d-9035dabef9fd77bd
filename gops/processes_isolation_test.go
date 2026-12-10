//go:build linux

package gops

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/duxlabs-dev/dux-gop/models"
	"github.com/shirou/gopsutil/v4/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestProcessCursorConcurrentClientsIndependent drives 16 clients polling the
// same GopsUtil at once, each with its own cursor chain. Every published CPU
// value must stay a sane machine share and every cursor must advance within its
// own chain; there is no shared baseline map a request could read another
// client's sample from.
func TestProcessCursorConcurrentClientsIndependent(t *testing.T) {
	const clients, rounds = 16, 6
	f := newFakeProc(t)
	var procs []*process.Process
	for pid := int32(100); pid < 112; pid++ {
		procs = append(procs, f.add(fakeProcess{pid: int(pid), ppid: 1, cpuTicks: 1000, start: uint64(1000 + pid)}))
	}
	util := procTestUtil(t, f, procs...)

	seedCursor := func(client int) string {
		entries := make([]processSample, 0, len(procs))
		now := time.Now().UnixMilli() - 5000
		for _, p := range procs {
			entries = append(entries, processSample{
				ProcessCursorData: models.ProcessCursorData{
					PID:       p.Pid,
					Ticks:     float64(client),
					Timestamp: now,
				},
				start: uint64(1000 + p.Pid),
			})
		}
		return encodeProcessCursor(entries)
	}

	var wg sync.WaitGroup
	errs := make(chan error, clients*rounds)
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(client int) {
			defer wg.Done()
			cursor := seedCursor(client)
			seen := map[string]bool{}
			for round := 0; round < rounds; round++ {
				res, err := util.GetProcessesWithOptions(ProcessOptions{
					EnableCPU: true, Cursor: cursor, Ctx: context.Background(),
				})
				if err != nil {
					errs <- fmt.Errorf("client %d round %d: %w", client, round, err)
					return
				}
				if res.Cursor == "" {
					errs <- fmt.Errorf("client %d round %d: empty cursor", client, round)
					return
				}
				if round > 0 && res.Cursor == cursor {
					errs <- fmt.Errorf("client %d round %d: cursor did not advance", client, round)
					return
				}
				if seen[res.Cursor] {
					errs <- fmt.Errorf("client %d round %d: cursor repeated in chain", client, round)
					return
				}
				seen[res.Cursor] = true
				for _, row := range res.Processes {
					if row.CPU < 0 || row.CPU > 100 || math.IsNaN(row.CPU) {
						errs <- fmt.Errorf("client %d round %d pid %d: impossible cpu %v",
							client, round, row.PID, row.CPU)
						return
					}
				}
				cursor = res.Cursor
			}
		}(c)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		assert.NoError(t, err)
	}
}

// TestProcessCursorSeedBaselineIsPerClient is the sharp isolation proof: each
// of 16 concurrent clients seeds a cursor with a DIFFERENT previous CPU tick
// count. The first response's CPU for every process must be the rate derived
// from that client's own seed; a leaked/shared baseline would compute a
// different value. The fake processes report a constant 10 CPU-seconds.
func TestProcessCursorSeedBaselineIsPerClient(t *testing.T) {
	const clients = 16
	f := newFakeProc(t)
	var procs []*process.Process
	for pid := int32(100); pid < 104; pid++ {
		procs = append(procs, f.add(fakeProcess{pid: int(pid), cpuTicks: 1000, start: uint64(700 + pid)}))
	}
	util := procTestUtil(t, f, procs...)
	util.numCPU = 4

	type roundResult struct {
		client int
		cpu    float64
	}
	results := make(chan roundResult, clients*len(procs))
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(client int) {
			defer wg.Done()
			seedTs := time.Now().UnixMilli() - 5000
			entries := make([]processSample, 0, len(procs))
			for _, p := range procs {
				entries = append(entries, processSample{
					ProcessCursorData: models.ProcessCursorData{
						PID:       p.Pid,
						Ticks:     float64(client), // distinct baseline per client
						Timestamp: seedTs,
					},
					start: uint64(700 + p.Pid),
				})
			}
			cursor := encodeProcessCursor(entries)
			res, err := util.GetProcessesWithOptions(ProcessOptions{
				EnableCPU: true, Cursor: cursor, Ctx: context.Background(),
			})
			if err != nil {
				t.Errorf("client %d: %v", client, err)
				return
			}
			for _, row := range res.Processes {
				results <- roundResult{client: client, cpu: row.CPU}
			}
		}(c)
	}
	wg.Wait()
	close(results)

	// The fixture reports 10 CPU-seconds per process and the seed is 5 wall
	// seconds back on a 4-core machine, so the published machine-share is
	// 5*(10-client) percent for clients 0..9 and exactly 0 for clients >= 10
	// (the CPU time did not increase relative to their seed).
	byClient := map[int][]float64{}
	for r := range results {
		byClient[r.client] = append(byClient[r.client], r.cpu)
	}
	require.Len(t, byClient, clients)
	for c, cpus := range byClient {
		require.Len(t, cpus, len(procs), "client %d must see every process", c)
		want := 0.0
		if c < 10 {
			want = 5 * float64(10-c)
		}
		for _, got := range cpus {
			assert.InDelta(t, want, got, 2.0,
				"client %d must rate from its own seed (want ~%.1f, got %v); cross-client leak?", c, want, got)
			assert.GreaterOrEqual(t, got, 0.0)
			assert.LessOrEqual(t, got, 100.0)
		}
	}
}

// TestProcessCursorStrictStartIdentifier is the unit-level mirror of the
// PID-reuse acceptance: missing, zero or mismatched start identifiers all
// mean "no baseline", while a matching nonzero start rates normally.
func TestProcessCursorStrictStartIdentifier(t *testing.T) {
	now := time.Now().UnixMilli()
	cases := []struct {
		name        string
		cursor      string
		wantCPUZero bool
	}{
		{
			name: "missing start field (legacy)",
			cursor: gzipB64(t, mustJSON(t, map[string]any{
				"t": now - 10_000, "pid": []int32{100},
				"cpu": []int64{5000}, "dt": []int64{0},
			})),
			wantCPUZero: true,
		},
		{
			name: "explicit zero start",
			cursor: encodeProcessCursor([]processSample{{
				ProcessCursorData: models.ProcessCursorData{PID: 100, Ticks: 5, Timestamp: now - 10_000},
				start:             0,
			}}),
			wantCPUZero: true,
		},
		{
			name: "foreign nonzero start (PID reused)",
			cursor: encodeProcessCursor([]processSample{{
				ProcessCursorData: models.ProcessCursorData{PID: 100, Ticks: 5, Timestamp: now - 10_000},
				start:             505,
			}}),
			wantCPUZero: true,
		},
		{
			name: "matching nonzero start (same process)",
			cursor: encodeProcessCursor([]processSample{{
				ProcessCursorData: models.ProcessCursorData{PID: 100, Ticks: 5, Timestamp: now - 10_000},
				start:             7,
			}}),
			wantCPUZero: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeProc(t)
			g := procTestUtil(t, f, f.add(fakeProcess{pid: 100, cpuTicks: 1000, start: 7}))
			res, err := g.GetProcessesWithOptions(ProcessOptions{
				EnableCPU: true, Cursor: tc.cursor, Ctx: context.Background(),
			})
			require.NoError(t, err)
			require.Len(t, res.Processes, 1)
			require.NotEmpty(t, res.Cursor, "every discarded/used baseline still returns a fresh cursor")
			if tc.wantCPUZero {
				assert.Zero(t, res.Processes[0].CPU, "foreign history must not produce a rate")
			} else {
				assert.Positive(t, res.Processes[0].CPU, "a matching start must keep the baseline")
			}
		})
	}
}

// TestProcessCursorRejectsOversizedEncoding bounds untrusted cursor input
// before base64/gzip work can allocate.
func TestProcessCursorRejectsOversizedEncoding(t *testing.T) {
	for _, size := range []int{maxCursorEncodedBytes, maxCursorEncodedBytes + 1, 8 << 20} {
		procs, net := decodeCursor(strings.Repeat("A", size))
		assert.Empty(t, procs, "size %d must be discarded", size)
		assert.Zero(t, net.at)
	}
}

// TestProcessCursorCanceledBaselineReturnsSnapshot proves a request whose
// context is already done during the first-snapshot wait returns promptly
// with a coherent, rate-free snapshot and a fresh usable cursor.
func TestProcessCursorCanceledBaselineReturnsSnapshot(t *testing.T) {
	f := newFakeProc(t)
	self := f.add(fakeProcess{pid: 100, cpuTicks: 1000, start: 7})
	util := procTestUtil(t, f, self)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	res, err := util.GetProcessesWithOptions(ProcessOptions{EnableCPU: true, Ctx: ctx})
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Len(t, res.Processes, 1)
	assert.Less(t, elapsed, cpuBaselineInterval, "a canceled baseline wait must not sleep the full interval")
	assert.Zero(t, res.Processes[0].CPU, "an interrupted single sample is not a rate")
	assert.NotEmpty(t, res.Cursor)

	// The fresh cursor is usable by a later, uncanceled request.
	res2, err := util.GetProcessesWithOptions(ProcessOptions{
		EnableCPU: true, Cursor: res.Cursor, Ctx: context.Background(),
	})
	require.NoError(t, err)
	require.Len(t, res2.Processes, 1)
	assert.NotEmpty(t, res2.Cursor)
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}
