package scanjob

import (
	"archive/zip"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

// blockingScanner holds every Run until release() is called, so tests can
// observe queued/running states deterministically. It counts invocations so
// de-duplication can be asserted.
type blockingScanner struct {
	mu      sync.Mutex
	runs    map[string]int
	started chan string
	gate    chan struct{}
}

func newBlockingScanner() *blockingScanner {
	return &blockingScanner{
		runs:    make(map[string]int),
		started: make(chan string, 64),
		gate:    make(chan struct{}),
	}
}

func (b *blockingScanner) Run(ctx context.Context, slug, version string, setStatus func(Status)) (*Result, error) {
	b.mu.Lock()
	b.runs[slug+"@"+version]++
	b.mu.Unlock()
	setStatus(StatusDownloading)
	setStatus(StatusScanning)
	select {
	case <-b.gate:
	case <-ctx.Done():
		return nil, context.Canceled
	}
	if ctx.Err() != nil {
		return nil, context.Canceled
	}
	return &Result{
		Findings: []Finding{{RuleID: "r", Severity: SevHigh, Key: slug + version}},
		Counts:   SeverityCounts{High: 1, Total: 1},
	}, nil
}

func (b *blockingScanner) runCount(key string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.runs[key]
}

func waitFor(t *testing.T, cond func() bool, timeout time.Duration, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting: %s", msg)
}

// waitStatus polls Get until the job reaches one of the wanted statuses.
func waitStatus(t *testing.T, m *Manager, id string, want ...Status) Status {
	t.Helper()
	wantSet := make(map[Status]bool, len(want))
	for _, s := range want {
		wantSet[s] = true
	}
	var got Status
	waitFor(t, func() bool {
		j, ok := m.Get(id)
		if !ok {
			return false
		}
		got = j.Status
		return wantSet[got]
	}, 3*time.Second, fmt.Sprintf("job %s to reach %v (got %s)", id, want, got))
	return got
}

// TestCancelBatchQueuedNeverStarts: queued jobs in a canceled batch must never
// reach a worker (no download/scan), and every job ends in a terminal state.
func TestCancelBatchQueuedNeverStarts(t *testing.T) {
	sc := newBlockingScanner()
	// One worker so jobs 2..N stay queued deterministically.
	m := New(Config{Concurrency: 1, Runner: sc})
	defer m.Close()

	batchID, jobs := m.EnqueueBatch("plug", "Plug", []string{"1.0", "2.0", "3.0", "4.0"}, false)
	if len(jobs) != 4 {
		t.Fatalf("got %d jobs, want 4", len(jobs))
	}

	// Let the first job start; the rest remain queued.
	waitFor(t, func() bool {
		j, _ := m.Get(jobs[0].ID)
		return j != nil && j.Status == StatusScanning
	}, 3*time.Second, "first job scanning")

	res, ok := m.CancelBatch(batchID)
	if !ok {
		t.Fatal("CancelBatch returned not-found for a live batch")
	}
	if res.Canceled != 4 {
		t.Errorf("Canceled = %d, want 4", res.Canceled)
	}
	if res.Running != 1 {
		t.Errorf("Running = %d, want 1", res.Running)
	}

	close(sc.gate) // let the running scan unwind

	// Every job must be terminal, and no job may show an intermediate state.
	waitFor(t, func() bool {
		for _, j := range m.List(batchID) {
			if !j.Status.Terminal() {
				return false
			}
		}
		return true
	}, 3*time.Second, "all batch jobs terminal")

	for _, j := range m.List(batchID) {
		if j.Status != StatusCanceled {
			t.Errorf("job %s status = %s, want canceled", j.ID, j.Status)
		}
	}
	// Only the first version ever entered a runner; the three queued ones never did.
	for _, v := range []string{"2.0", "3.0", "4.0"} {
		if n := sc.runCount("plug@" + v); n != 0 {
			t.Errorf("queued version %s ran %d times after batch cancel, want 0", v, n)
		}
	}
	if n := sc.runCount("plug@1.0"); n != 1 {
		t.Errorf("running version ran %d times, want 1", n)
	}
}

// TestCancelBatchIdempotentAndFinal: after cancellation, no later event/query
// shows an intermediate state, and a second cancel is a no-op.
func TestCancelBatchIdempotentAndFinal(t *testing.T) {
	sc := newBlockingScanner()
	m := New(Config{Concurrency: 2, Runner: sc})
	defer m.Close()

	ch, unsub := m.Subscribe()
	defer unsub()

	batchID, jobs := m.EnqueueBatch("plug", "Plug", []string{"1.0", "2.0"}, false)
	waitFor(t, func() bool { return sc.runCount("plug@1.0")+sc.runCount("plug@2.0") == 2 }, 3*time.Second, "both running")

	if _, ok := m.CancelBatch(batchID); !ok {
		t.Fatal("first CancelBatch failed")
	}
	if res, ok := m.CancelBatch(batchID); !ok || res.Canceled != 0 {
		t.Errorf("second CancelBatch: ok=%v res=%+v, want ok with 0 canceled", ok, res)
	}
	close(sc.gate)

	waitFor(t, func() bool {
		for _, j := range m.List(batchID) {
			if !j.Status.Terminal() {
				return false
			}
		}
		return true
	}, 3*time.Second, "terminal")

	// Snapshot the event channel contents up to this point; events already
	// buffered before the cancel (historical queued/scanning snapshots) are
	// allowed. What must never happen is a NEW intermediate event afterwards.
	nExisting := len(ch)
	for i := 0; i < nExisting; i++ {
		<-ch
	}
	select {
	case ev := <-ch:
		if ev.Job != nil && !ev.Job.Status.Terminal() {
			t.Fatalf("intermediate event emitted after cancel: %s", ev.Job.Status)
		}
	case <-time.After(150 * time.Millisecond):
	}

	for _, j := range jobs {
		got, _ := m.Get(j.ID)
		if got.Status != StatusCanceled {
			t.Errorf("job %s = %s, want canceled", j.ID, got.Status)
		}
	}
}

// TestConcurrentDuplicateSubmissionRunsOnce: N concurrent submissions of the
// same plugin version must share one in-flight job and produce exactly one
// scan (one conclusion), even while no cached result exists yet.
func TestConcurrentDuplicateSubmissionRunsOnce(t *testing.T) {
	sc := newBlockingScanner()
	m := New(Config{Concurrency: 4, Runner: sc})
	defer m.Close()

	const n = 16
	var wg sync.WaitGroup
	ids := make(chan string, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			j := m.Enqueue("plug", "Plug", "9.9", "", false)
			ids <- j.ID
		}()
	}
	close(start)
	wg.Wait()
	close(ids)

	unique := make(map[string]struct{})
	var onlyID string
	for id := range ids {
		unique[id] = struct{}{}
		onlyID = id
	}
	if len(unique) != 1 {
		t.Fatalf("concurrent duplicates produced %d distinct jobs, want 1", len(unique))
	}

	waitFor(t, func() bool { return sc.runCount("plug@9.9") == 1 }, 3*time.Second, "single scan start")
	close(sc.gate)
	waitStatus(t, m, onlyID, StatusDone)

	if sc.runCount("plug@9.9") != 1 {
		t.Fatalf("version scanned %d times, want exactly 1", sc.runCount("plug@9.9"))
	}
}

// TestDuplicateInflightSharesResult: a second submission while the first is
// running returns the same job; once done, further submissions reuse the cache.
func TestDuplicateInflightSharesResult(t *testing.T) {
	sc := newBlockingScanner()
	m := New(Config{Concurrency: 2, Runner: sc})
	defer m.Close()

	first := m.Enqueue("plug", "Plug", "5.5", "", false)
	waitFor(t, func() bool { return sc.runCount("plug@5.5") == 1 }, 3*time.Second, "first scan running")

	second := m.Enqueue("plug", "Plug", "5.5", "", false)
	if second.ID != first.ID {
		t.Fatalf("in-flight duplicate got new job %s, want shared %s", second.ID, first.ID)
	}
	if sc.runCount("plug@5.5") != 1 {
		t.Fatal("duplicate submission triggered a second scan")
	}

	// force must not start a concurrent second scan of an in-flight version.
	forced := m.Enqueue("plug", "Plug", "5.5", "", true)
	if forced.ID != first.ID {
		t.Fatalf("force on in-flight version created job %s, want shared %s", forced.ID, first.ID)
	}

	close(sc.gate)
	waitStatus(t, m, first.ID, StatusDone)
	doneFirst, _ := m.Get(first.ID)

	// After completion the result is cached: new submissions return a fresh
	// done job immediately and still no extra scan runs.
	cached := m.Enqueue("plug", "Plug", "5.5", "", false)
	if cached.Status != StatusDone || !cached.FromCache || cached.ID == first.ID {
		t.Errorf("post-completion reuse wrong: status=%s cache=%v sameID=%v", cached.Status, cached.FromCache, cached.ID == first.ID)
	}
	if sc.runCount("plug@5.5") != 1 {
		t.Fatalf("version scanned %d times, want exactly 1", sc.runCount("plug@5.5"))
	}
	// The cached clone must carry the same immutable conclusion as the original.
	if cached.Counts.Total != doneFirst.Counts.Total || len(cached.Findings) != len(doneFirst.Findings) {
		t.Error("cached result disagrees with the original conclusion")
	}
}

// waitInflightFree blocks until no in-flight slot remains for a version, i.e.
// any prior worker has fully unwound. Test-only synchronization point.
func waitInflightFree(t *testing.T, m *Manager, slug, version string) {
	t.Helper()
	key := cacheKey(slug, version)
	waitFor(t, func() bool {
		m.mu.RLock()
		_, busy := m.inflight[key]
		m.mu.RUnlock()
		return !busy
	}, 3*time.Second, "in-flight slot for "+key+" to be released")
}

// TestResubmitAfterCancelSucceeds: a canceled version can be resubmitted and
// completes with a result — cancellation never leaves an un-retryable version.
func TestResubmitAfterCancelSucceeds(t *testing.T) {
	sc := newBlockingScanner()
	m := New(Config{Concurrency: 2, Runner: sc})
	defer m.Close()

	first := m.Enqueue("plug", "Plug", "7.7", "", false)
	waitFor(t, func() bool { return sc.runCount("plug@7.7") == 1 }, 3*time.Second, "running")
	if !m.Cancel(first.ID) {
		t.Fatal("cancel failed")
	}
	waitStatus(t, m, first.ID, StatusCanceled)
	close(sc.gate)
	waitInflightFree(t, m, "plug", "7.7")

	// New gate for the retry.
	sc.gate = make(chan struct{})
	retry := m.Enqueue("plug", "Plug", "7.7", "", false)
	if retry.ID == first.ID {
		t.Fatal("resubmission returned the canceled job instead of scheduling a new one")
	}
	waitFor(t, func() bool { return sc.runCount("plug@7.7") == 2 }, 3*time.Second, "retry scan starts")
	close(sc.gate)
	waitStatus(t, m, retry.ID, StatusDone)
}

// TestDuplicateAcrossBatchesTrackedInBoth: when a batch contains a version
// already in flight from another batch, CancelBatch still stops the shared job.
func TestDuplicateAcrossBatchesTrackedInBoth(t *testing.T) {
	sc := newBlockingScanner()
	m := New(Config{Concurrency: 2, Runner: sc})
	defer m.Close()

	b1, j1 := m.EnqueueBatch("plug", "Plug", []string{"1.0"}, false)
	waitFor(t, func() bool { return sc.runCount("plug@1.0") == 1 }, 3*time.Second, "b1 running")

	b2, j2 := m.EnqueueBatch("plug", "Plug", []string{"1.0"}, false)
	if j2[0].ID != j1[0].ID {
		t.Fatal("cross-batch duplicate did not share the in-flight job")
	}
	info, ok := m.Batch(b2)
	if !ok || len(info.JobIDs) != 1 || info.JobIDs[0] != j1[0].ID {
		t.Fatalf("batch %s did not link the shared job: %+v ok=%v", b2, info, ok)
	}

	if res, ok := m.CancelBatch(b2); !ok || res.Canceled != 1 {
		t.Fatalf("CancelBatch via second batch failed: %+v ok=%v", res, ok)
	}
	close(sc.gate)
	waitStatus(t, m, j1[0].ID, StatusCanceled)

	// Both batch views now show a terminal job.
	for _, b := range []string{b1, b2} {
		for _, j := range m.List(b) {
			if !j.Status.Terminal() {
				t.Errorf("batch %s has non-terminal job %s", b, j.Status)
			}
		}
	}
}

// TestReaperSkipsPinnedAndRescansAfterReap: a pinned directory is never
// removed; after it is unpinned and reaped, a rescan rebuilds it successfully.
func TestReaperSkipsPinnedAndRescansAfterReap(t *testing.T) {
	cacheDir := t.TempDir()
	srcDir, _ := (&Runner{CacheDir: cacheDir}).versionPaths("plug", "1.0")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	big := filepath.Join(srcDir, "plugin.php")
	if err := os.WriteFile(big, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}

	r := &Runner{CacheDir: cacheDir}

	// With the directory pinned, even a tiny cap cannot reap it.
	r.pin(srcDir)
	r.reapOnce(1) // force reaping pressure
	if _, err := os.Stat(big); err != nil {
		t.Fatalf("pinned directory was reaped: %v", err)
	}
	r.unpin(srcDir)

	// Once unpinned, the reaper removes it.
	r.reapOnce(1)
	if _, err := os.Stat(srcDir); !os.IsNotExist(err) {
		t.Fatalf("unpinned dir not reaped, stat err=%v", err)
	}

	// A fresh scan re-downloads into a clean directory and completes.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeTestZip(t, w)
	}))
	defer srv.Close()

	r.HTTP = &http.Client{Transport: rewriter{base: srv.URL}}
	dir, err := r.ensureExtracted(context.Background(), "plug", "1.0")
	if err != nil {
		t.Fatalf("rescan after reap failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, ".extracted")); err != nil {
		t.Fatalf("extraction marker missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "plugin", "main.php")); err != nil {
		t.Fatalf("re-extracted source missing: %v", err)
	}
}

// writeTestZip streams a minimal valid plugin zip to the response.
func writeTestZip(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	zw := zip.NewWriter(w)
	f, err := zw.Create("plugin/main.php")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("<?php echo 1;")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
}

// rewriter maps every request onto the test server regardless of host.
type rewriter struct{ base string }

func (r rewriter) RoundTrip(req *http.Request) (*http.Response, error) {
	base, err := url.Parse(r.base)
	if err != nil {
		return nil, err
	}
	req2 := req.Clone(req.Context())
	req2.URL.Scheme = base.Scheme
	req2.URL.Host = base.Host
	req2.Host = base.Host
	return http.DefaultTransport.RoundTrip(req2)
}

// TestReaperConcurrentRunNoHalfDirectory: while a Run holds its pins, repeated
// reap cycles must never delete the directory the scan reads from.
func TestReaperConcurrentRunNoHalfDirectory(t *testing.T) {
	cacheDir := t.TempDir()
	r := &Runner{CacheDir: cacheDir, HTTP: &http.Client{Transport: rewriter{base: "http://invalid.invalid"}}}

	// Simulate the pinned window of a real Run without network: build the dir,
	// pin exactly what Run pins, hammer the reaper, then verify contents intact.
	srcDir, zipPath := r.versionPaths("plug", "2.0")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(srcDir, ".extracted")
	file := filepath.Join(srcDir, "code.php")
	if err := os.WriteFile(marker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("<?php // content"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(zipPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(zipPath, []byte("zip"), 0o644); err != nil {
		t.Fatal(err)
	}

	r.pin(srcDir)
	r.pin(zipPath)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				r.reapOnce(0) // cap of zero reaps everything evictable
				if _, err := os.ReadFile(file); err != nil {
					t.Errorf("in-use source file vanished: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	r.unpin(srcDir)
	r.unpin(zipPath)

	if _, err := os.Stat(file); err != nil {
		t.Fatalf("pinned source removed during concurrent reaps: %v", err)
	}
	if _, err := os.Stat(zipPath); err != nil {
		t.Fatalf("pinned zip removed during concurrent reaps: %v", err)
	}
}

// TestReaperPerf500Dirs: a single reap cycle over 500 version directories must
// finish inside the 2s budget even when everything is reaped. Directory
// creation on Windows/Defender is slow, so setup time is excluded from the
// measured reap cycle.
func TestReaperPerf500Dirs(t *testing.T) {
	cacheDir := t.TempDir()
	r := &Runner{CacheDir: cacheDir}
	for i := 0; i < 500; i++ {
		dir := filepath.Join(cacheDir, "src", "plug", "v"+strconv.Itoa(i))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "f.php"), make([]byte, 2048), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Warm the file cache with an enumeration-only cycle (cap above total).
	r.reapOnce(1 << 40)

	start := time.Now()
	r.reapOnce(0)
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("reap over 500 dirs took %s, want <= 2s", elapsed)
	}
	t.Logf("single reap cycle over 500 dirs: %s", elapsed)
	left, _ := os.ReadDir(filepath.Join(cacheDir, "src", "plug"))
	if len(left) != 0 {
		t.Fatalf("reap left %d dirs, want 0", len(left))
	}
}

// TestCancelBatchPerf200Queued: cancelling 200 queued tasks must stay under the
// 300ms P95 budget. All jobs are queued (single worker, blocked first job).
func TestCancelBatchPerf200Queued(t *testing.T) {
	sc := newBlockingScanner()
	m := New(Config{Concurrency: 1, Runner: sc})
	defer m.Close()

	versions := make([]string, 200)
	for i := range versions {
		versions[i] = "v" + strconv.Itoa(i)
	}
	batchID, jobs := m.EnqueueBatch("plug", "Plug", versions, false)
	waitFor(t, func() bool {
		j, _ := m.Get(jobs[0].ID)
		return j != nil && j.Status == StatusScanning
	}, 3*time.Second, "first job scanning")

	start := time.Now()
	res, ok := m.CancelBatch(batchID)
	elapsed := time.Since(start)
	if !ok {
		t.Fatal("cancel failed")
	}
	if res.Canceled != 200 {
		t.Fatalf("canceled %d, want 200", res.Canceled)
	}
	if elapsed > 300*time.Millisecond {
		t.Fatalf("CancelBatch of 200 jobs took %s, want <= 300ms", elapsed)
	}
	close(sc.gate)
	t.Logf("CancelBatch(200) elapsed=%s", elapsed)
}

// TestCacheHitPerf: a repeated submission with a warm cache must stay well under
// the 150ms P95 budget.
func TestCacheHitPerf(t *testing.T) {
	m := New(Config{Concurrency: 1, Runner: &Runner{}})
	m.cache[cacheKey("plug", "1.0")] = &Job{
		Slug: "plug", Version: "1.0", Status: StatusDone,
		Findings: []Finding{{RuleID: "a", Severity: SevHigh, Key: "k"}},
		Counts:   SeverityCounts{High: 1, Total: 1},
	}
	const n = 200
	var max time.Duration
	for i := 0; i < n; i++ {
		start := time.Now()
		j := m.Enqueue("plug", "Plug", "1.0", "", false)
		d := time.Since(start)
		if d > max {
			max = d
		}
		if j.Status != StatusDone || !j.FromCache {
			t.Fatalf("cache hit wrong status=%s cache=%v", j.Status, j.FromCache)
		}
	}
	if max > 150*time.Millisecond {
		t.Fatalf("warm-cache Enqueue max %s, want <= 150ms", max)
	}
	t.Logf("warm-cache Enqueue max over %d = %s", n, max)
}

// TestCancelAndReapLeaveNoZombies: batch cancel concurrent with reaping must
// not leave a version that is both unfinished and un-retryable.
func TestCancelAndReapLeaveNoZombies(t *testing.T) {
	cacheDir := t.TempDir()
	runner := &Runner{CacheDir: cacheDir}
	sc := newBlockingScanner()
	m := New(Config{Concurrency: 4, Runner: sc})
	defer m.Close()

	// Pre-create version dirs that the reaper is free to evict once unpinned.
	for i := 0; i < 10; i++ {
		dir := filepath.Join(cacheDir, "src", "plug", "z"+strconv.Itoa(i))
		_ = os.MkdirAll(dir, 0o755)
	}

	batchID, jobs := m.EnqueueBatch("plug", "Plug", []string{"z0", "z1", "z2", "z3"}, false)
	waitFor(t, func() bool {
		c := 0
		for _, j := range jobs {
			got, _ := m.Get(j.ID)
			if got != nil && (got.Status == StatusScanning || got.Status == StatusDownloading) {
				c++
			}
		}
		return c >= 1
	}, 3*time.Second, "at least one job running")

	stopReap := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopReap:
				return
			default:
				runner.reapOnce(0)
			}
		}
	}()

	res, ok := m.CancelBatch(batchID)
	if !ok || res.Canceled != 4 {
		t.Fatalf("cancel batch: ok=%v res=%+v", ok, res)
	}
	close(sc.gate)
	close(stopReap)
	wg.Wait()

	waitFor(t, func() bool {
		for _, j := range m.List(batchID) {
			if !j.Status.Terminal() {
				return false
			}
		}
		return true
	}, 3*time.Second, "all terminal")

	// Every canceled version must be re-submittable: the inflight slot is free.
	for _, v := range []string{"z0", "z1", "z2", "z3"} {
		waitInflightFree(t, m, "plug", v)
		j := m.Enqueue("plug", "Plug", v, "", false)
		if j.Status == StatusCanceled {
			t.Fatalf("version %s resubmission returned a canceled zombie job", v)
		}
	}
}
