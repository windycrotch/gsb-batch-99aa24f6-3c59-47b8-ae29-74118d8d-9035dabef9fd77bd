package server_test

// Manual soak check (opt-in, not part of the default suite): run with
//   MAGELLAN_SOAK_TEST=1 go test ./internal/server/ -run TestSoakManual -v
// Verifies the daemon's memory and goroutine footprint stay bounded under the
// acceptance load shape (a short proxy for the 10-minute/64MB budget).

import (
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openchami/magellan/internal/server"
	"github.com/stmcginnis/gofish/schemas"
)

func TestSoakManual(t *testing.T) {
	if os.Getenv("MAGELLAN_SOAK_TEST") == "" {
		t.Skip("set MAGELLAN_SOAK_TEST=1 to run the soak check")
	}
	const numBMCs, numCallers = 8, 32
	mocks := make([]*controlledMock, numBMCs)
	for i := range mocks {
		mocks[i] = newControlledMock(t, schemas.OnPowerState)
	}
	baseURL, shutdown, wait := startDaemon(t, server.Config{})

	var stop atomic.Bool
	var wg sync.WaitGroup
	// Drain the mocks' reset-signal channels; the soak makes far more resets
	// than the channel buffers, and a full channel would block the mock.
	for _, m := range mocks {
		go func(m *controlledMock) {
			for range m.resets {
			}
		}(m)
	}
	for c := 0; c < numCallers; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, MaxIdleConnsPerHost: 4}}
			ops := []string{"off", "on"}
			for i := 0; !stop.Load(); i++ {
				m := mocks[(c+i)%numBMCs]
				if i%2 == 0 {
					body := fmt.Sprintf(`{"bmc":%q,"system":"Node0","operation":%q}`, m.srv.URL, ops[(c+i)%2])
					res, err := client.Post(baseURL+"/v1/power", "application/json", strings.NewReader(body))
					if err == nil {
						_, _ = io.Copy(io.Discard, res.Body)
						_ = res.Body.Close()
					}
				} else {
					res, err := client.Get(fmt.Sprintf("%s/v1/power?bmc=%s&system=Node0", baseURL, m.srv.URL))
					if err == nil {
						_, _ = io.Copy(io.Discard, res.Body)
						_ = res.Body.Close()
					}
				}
			}
		}(c)
	}

	sample := func() (uint64, int) {
		runtime.GC()
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapAlloc, runtime.NumGoroutine()
	}
	time.Sleep(5 * time.Second)
	heap0, gor0 := sample()
	t.Logf("baseline: heap=%dMB goroutines=%d", heap0>>20, gor0)
	time.Sleep(10 * time.Second)
	heap1, gor1 := sample()
	t.Logf("after 50s: heap=%dMB goroutines=%d", heap1>>20, gor1)
	stop.Store(true)
	wg.Wait()
	shutdown()
	<-wait
	time.Sleep(time.Second)
	heap2, gor2 := sample()
	t.Logf("post-shutdown: heap=%dMB goroutines=%d", heap2>>20, gor2)

	growth := int64(heap1) - int64(heap0)
	t.Logf("heap growth over 50s: %dMB (64MB budget is for 10min)", growth>>20)
	if growth > 32*(1<<20) {
		t.Fatalf("heap grew %dMB in 50s — would exceed the 64MB/10min budget", growth>>20)
	}
	if gor2 > gor0+20 {
		t.Fatalf("goroutines after shutdown = %d, baseline was %d", gor2, gor0)
	}
}
