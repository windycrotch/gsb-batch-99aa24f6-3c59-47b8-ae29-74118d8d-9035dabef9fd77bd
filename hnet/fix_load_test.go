//go:build fixcvload

package hnet

// Full-scale budget validation for the convergence fix: 200 concurrent
// connections (100 persistent baseline sessions + 50 duplicate-login groups of
// 2 sessions each), each group starting a spectate relationship and
// disconnecting. Run with:
//
//	go test ./hnet/ -tags fixcvload -run TestFixCV79085LoadBudget200 -count=1 -v
//
// This file is excluded from the default probe builds.

import (
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

type fixcvLatencyStats struct {
	mu      sync.Mutex
	samples []time.Duration
}

func (l *fixcvLatencyStats) add(d time.Duration) {
	l.mu.Lock()
	l.samples = append(l.samples, d)
	l.mu.Unlock()
}

func (l *fixcvLatencyStats) percentile(p float64) time.Duration {
	l.mu.Lock()
	samples := append([]time.Duration(nil), l.samples...)
	l.mu.Unlock()

	if len(samples) == 0 {
		return 0
	}

	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })

	index := int(float64(len(samples)-1) * p)
	if index < 0 {
		index = 0
	}
	if index >= len(samples) {
		index = len(samples) - 1
	}

	return samples[index]
}

func fixcvMemStats() (heapAlloc, sys uint64, goroutines int) {
	runtime.GC()
	runtime.GC()

	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)

	return stats.HeapAlloc, stats.Sys, runtime.NumGoroutine()
}

func TestFixCV79085LoadBudget200(t *testing.T) {
	const (
		baselineCount = 100
		groupCount    = 50
		deadline      = 5 * time.Second
	)

	server := fixcvNewServer(t)

	recorder := fixcvInstallLoginFake(t, func(username string) uint32 {
		var id uint32

		switch {
		case len(username) > 5 && username[:5] == "base-":
			var index int
			_, err := fmt.Sscanf(username, "base-%d", &index)
			if err != nil {
				t.Fatalf("bad baseline name %q", username)
			}
			id = 1000 + uint32(index)
		case len(username) > 4 && username[:4] == "dup-":
			var group int
			_, err := fmt.Sscanf(username, "dup-%d-", &group)
			if err != nil {
				t.Fatalf("bad duplicate name %q", username)
			}
			id = 2000 + uint32(group)
		default:
			t.Fatalf("unexpected login username %q", username)
		}

		return id
	})

	// --- Establish the persistent baseline set (100 connections) ----------
	type baselineConn struct {
		client *fixcvClient
		player *Player
	}

	baselines := make([]*baselineConn, baselineCount)
	baselineLatencies := &fixcvLatencyStats{}

	var baselineWG sync.WaitGroup
	baselineSem := make(chan struct{}, 50)

	for i := 0; i < baselineCount; i++ {
		baselineWG.Add(1)

		go func(index int) {
			defer baselineWG.Done()

			baselineSem <- struct{}{}
			defer func() { <-baselineSem }()

			name := fmt.Sprintf("base-%d", index)
			client, serverEnd := fixcvDialPipe(t)
			go server.HandleConnection(serverEnd)

			start := time.Now()
			client.login(t, name)
			baselineLatencies.add(time.Since(start))

			baselines[index] = &baselineConn{
				client: client,
				player: recorder.get(name),
			}
		}(i)
	}

	baselineWG.Wait()

	if count := server.Players.Count(); count != baselineCount {
		t.Fatalf("baseline online count=%d want %d", count, baselineCount)
	}

	baselineHeapBefore, baselineSysBefore, goroutinesBefore := fixcvMemStats()
	t.Logf("baseline established: count=%d heap=%dKB sys=%dKB goroutines=%d",
		server.Players.Count(), baselineHeapBefore/1024, baselineSysBefore/1024, goroutinesBefore)
	t.Logf("baseline login latency p50=%s p95=%s p99=%s",
		baselineLatencies.percentile(0.50),
		baselineLatencies.percentile(0.95),
		baselineLatencies.percentile(0.99),
	)

	// --- 50 duplicate-login groups, each with spectate + disconnect ------
	dupLatencies := &fixcvLatencyStats{}

	var groupWG sync.WaitGroup
	groupSem := make(chan struct{}, groupCount)

	for group := 0; group < groupCount; group++ {
		groupWG.Add(1)

		go func(group int) {
			defer groupWG.Done()

			groupSem <- struct{}{}
			defer func() { <-groupSem }()

			hostIndex := group % baselineCount
			host := baselines[hostIndex].player
			hostClient := baselines[hostIndex].client
			hostID := uint32(1000 + hostIndex)

			// First session of the account on machine A.
			clientA, serverEndA := fixcvDialPipe(t)
			go server.HandleConnection(serverEndA)

			nameA := fmt.Sprintf("dup-%d-a", group)
			startA := time.Now()
			clientA.login(t, nameA)
			dupLatencies.add(time.Since(startA))

			// Second session on machine B: duplicate login kicks A.
			clientB, serverEndB := fixcvDialPipe(t)
			go server.HandleConnection(serverEndB)

			nameB := fmt.Sprintf("dup-%d-b", group)
			startB := time.Now()
			clientB.login(t, nameB)
			dupLatencies.add(time.Since(startB))

			playerB := recorder.get(nameB)
			playerA := recorder.get(nameA)

			if server.Players.ByID(2000+uint32(group)) != playerB {
				t.Errorf("group %d: newest duplicate session not registered", group)
			}

			if server.Players.ByID(2000+uint32(group)) == playerA {
				t.Errorf("group %d: evicted first session still owns the account", group)
			}

			// A must be revoked and closed by the kick.
			if _, ok := clientA.col.waitID(SERVER_LOGIN_REVOKED, deadline); !ok {
				t.Errorf("group %d: old session did not receive revoke", group)
			}

			if !clientA.col.waitError(deadline) {
				t.Errorf("group %d: old session connection stayed open", group)
			}

			// B starts spectating the assigned baseline host.
			clientB.writePacket(CLIENT_START_SPECTATING, &SpectateRequest{UserId: hostID})

			if _, ok := hostClient.col.waitID(SERVER_START_SPECTATING, deadline); !ok {
				t.Errorf("group %d: host %d did not receive START", group, hostIndex)
			}

			fixcvWaitUntil(t, deadline, func() bool {
				return host.Spectators.Count() >= 1 && playerB.CurrentHost() == host
			}, fmt.Sprintf("group %d spectate edge", group))

			// Exercise a status broadcast to the spectator.
			playing := &Status{
				UserId: hostID,
				Action: ACTION_PLAYING,
				Beatmap: &BeatmapInfo{
					Checksum: "checksum",
					Id:       int32(hostIndex),
					Artist:   "artist",
					Title:    "title",
					Version:  "version",
				},
				Watching: "",
				Mods:     &Mods{},
			}
			hostClient.writePacket(CLIENT_CHANGE_STATUS, playing)

			if _, ok := clientB.col.waitID(SERVER_SPECTATE_STATUS_UPDATE, deadline); !ok {
				t.Errorf("group %d: spectator did not receive status update", group)
			}

			// Spectator disconnects (abrupt close): cleanup must be driven by
			// the connection close, not a STOP request.
			clientB.close()

			fixcvWaitUntil(t, deadline, func() bool {
				return host.Spectators.Count() == 0 && playerB.CurrentHost() == nil
			}, fmt.Sprintf("group %d spectator cleanup", group))

			clientA.close()
		}(group)
	}

	groupWG.Wait()

	// --- Post-stress invariants ------------------------------------------
	fixcvWaitUntil(t, deadline, func() bool {
		return server.Players.Count() == baselineCount
	}, "online set did not return to the baseline size")

	for group := 0; group < groupCount; group++ {
		if server.Players.ByID(2000+uint32(group)) != nil {
			t.Fatalf("duplicate account %d still online after stress", group)
		}
	}

	spectatorEdges := 0
	for _, baseline := range baselines {
		spectatorEdges += baseline.player.Spectators.Count()
	}

	if spectatorEdges != 0 {
		t.Fatalf("spectator relationships after stress=%d want 0", spectatorEdges)
	}

	dupP95 := dupLatencies.percentile(0.95)
	dupP99 := dupLatencies.percentile(0.99)
	dupP50 := dupLatencies.percentile(0.50)

	t.Logf("duplicate-login latency samples=%d p50=%s p95=%s p99=%s",
		len(dupLatencies.samples), dupP50, dupP95, dupP99)

	if dupP95 > 300*time.Millisecond {
		t.Errorf("login P95=%s exceeds 300ms budget", dupP95)
	}

	if dupP99 > 800*time.Millisecond {
		t.Errorf("login P99=%s exceeds 800ms budget", dupP99)
	}

	heapAfter, sysAfter, goroutinesAfter := fixcvMemStats()
	heapGrowth := int64(heapAfter) - int64(baselineHeapBefore)
	sysGrowth := int64(sysAfter) - int64(baselineSysBefore)

	t.Logf("after stress: count=%d spectatorEdges=%d heap=%dKB (growth=%dKB) sys=%dKB (growth=%dKB) goroutines=%d (before=%d)",
		server.Players.Count(), spectatorEdges,
		heapAfter/1024, heapGrowth/1024,
		sysAfter/1024, sysGrowth/1024,
		goroutinesAfter, goroutinesBefore)

	if heapGrowth > 64*1024*1024 {
		t.Errorf("heap growth %d bytes exceeds 64MB", heapGrowth)
	}

	// --- Close the baseline set too; everything must drain ---------------
	for _, baseline := range baselines {
		baseline.client.close()
	}

	fixcvWaitUntil(t, deadline, func() bool {
		return server.Players.Count() == 0
	}, "registry did not drain after closing baseline connections")

	time.Sleep(200 * time.Millisecond)

	heapFinal, _, goroutinesFinal := fixcvMemStats()
	t.Logf("after full close: count=%d heap=%dKB goroutines=%d (baseline goroutines=%d)",
		server.Players.Count(), heapFinal/1024, goroutinesFinal, goroutinesBefore)

	if server.Players.Count() != 0 {
		t.Fatalf("final registry count=%d want 0", server.Players.Count())
	}
}
