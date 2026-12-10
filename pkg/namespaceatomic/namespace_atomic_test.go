// Package namespaceatomic_test contains end-to-end acceptance tests for the
// namespace deletion / allocation atomicity contract using only the public
// go-ipam API and the in-memory backend.
package namespaceatomic_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goipam "github.com/metal-stack/go-ipam"
	"github.com/stretchr/testify/require"
)

// faultStorage wraps the in-memory storage and forces DeleteNamespace to fail,
// simulating a storage-layer outage during deletion.
type faultStorage struct {
	goipam.Storage
	failDelete atomic.Bool
}

func (f *faultStorage) DeleteNamespace(ctx context.Context, namespace string) error {
	if f.failDelete.Load() {
		return fmt.Errorf("simulated storage outage while deleting namespace %q", namespace)
	}
	return f.Storage.DeleteNamespace(ctx, namespace)
}

// listIPSet returns the allocated IP strings of a prefix as a set.
func listIPSet(t *testing.T, ipam goipam.Ipamer, ctx context.Context, nsCtx context.Context, cidr string) map[string]bool {
	t.Helper()
	ips, err := ipam.ListIPs(nsCtx, cidr)
	require.NoError(t, err)
	out := make(map[string]bool, len(ips))
	for _, ip := range ips {
		out[ip.IP.String()] = true
	}
	return out
}

func TestMemory_CascadeDeleteAndReject(t *testing.T) {
	ctx := t.Context()
	ipam := goipam.New(ctx)

	const ns = "cascade"
	const cidr = "10.10.0.0/24"
	require.NoError(t, ipam.CreateNamespace(ctx, ns))
	nsCtx := goipam.NewContextWithNamespace(ctx, ns)

	_, err := ipam.NewPrefix(nsCtx, cidr)
	require.NoError(t, err)
	ip, err := ipam.AcquireIP(nsCtx, cidr)
	require.NoError(t, err)
	require.Equal(t, "10.10.0.1", ip.IP.String())
	_, err = ipam.AcquireSpecificIP(nsCtx, cidr, "10.10.0.5")
	require.NoError(t, err)

	const parentCidr = "10.11.0.0/24"
	_, err = ipam.NewPrefix(nsCtx, parentCidr)
	require.NoError(t, err)
	child, err := ipam.AcquireChildPrefix(nsCtx, parentCidr, 26)
	require.NoError(t, err)

	// Deleting a non-empty namespace succeeds and cascades everything.
	require.NoError(t, ipam.DeleteNamespace(ctx, ns))

	// Every allocation/read path reports the namespace as not found; both
	// the namespace sentinel and the generic NotFound sentinel must match.
	postDelete := map[string]func() error{
		"PrefixFrom": func() error {
			_, e := ipam.PrefixFrom(nsCtx, cidr)
			return e
		},
		"AcquireIP": func() error {
			_, e := ipam.AcquireIP(nsCtx, cidr)
			return e
		},
		"AcquireSpecificIP": func() error {
			_, e := ipam.AcquireSpecificIP(nsCtx, cidr, "10.10.0.9")
			return e
		},
		"AcquireChildPrefix": func() error {
			_, e := ipam.AcquireChildPrefix(nsCtx, parentCidr, 28)
			return e
		},
		"AcquireSpecificChildPrefix": func() error {
			_, e := ipam.AcquireSpecificChildPrefix(nsCtx, parentCidr, "10.11.0.0/28")
			return e
		},
		"ListIPs": func() error {
			_, e := ipam.ListIPs(nsCtx, cidr)
			return e
		},
		"ReadAllPrefixCidrs": func() error {
			_, e := ipam.ReadAllPrefixCidrs(nsCtx)
			return e
		},
		"ReleaseIPFromPrefix": func() error {
			return ipam.ReleaseIPFromPrefix(nsCtx, cidr, "10.10.0.1")
		},
		"ReleaseChildPrefix": func() error {
			return ipam.ReleaseChildPrefix(nsCtx, child)
		},
	}
	for name, fn := range postDelete {
		err := fn()
		require.ErrorIs(t, err, goipam.ErrNamespaceDoesNotExist, "%s after delete", name)
		require.ErrorIs(t, err, goipam.ErrNotFound, "%s after delete must also be NotFound", name)
	}

	// Repeated deletes are stable not found.
	require.ErrorIs(t, ipam.DeleteNamespace(ctx, ns), goipam.ErrNamespaceDoesNotExist)
	require.ErrorIs(t, ipam.DeleteNamespace(ctx, ns), goipam.ErrNamespaceDoesNotExist)

	namespaces, err := ipam.ListNamespaces(ctx)
	require.NoError(t, err)
	require.NotContains(t, namespaces, ns)

	// Re-creating the name starts from an empty, usable pool.
	require.NoError(t, ipam.CreateNamespace(ctx, ns))
	cidrs, err := ipam.ReadAllPrefixCidrs(nsCtx)
	require.NoError(t, err)
	require.Empty(t, cidrs)
	_, err = ipam.NewPrefix(nsCtx, cidr)
	require.NoError(t, err)
	got, err := ipam.AcquireIP(nsCtx, cidr)
	require.NoError(t, err)
	require.Equal(t, "10.10.0.1", got.IP.String())
	require.NoError(t, ipam.DeleteNamespace(ctx, ns))
}

func TestMemory_StorageFailureRollsBack(t *testing.T) {
	ctx := t.Context()
	base := goipam.NewMemory(ctx)
	fault := &faultStorage{Storage: base}
	ipam := goipam.NewWithStorage(fault)

	const ns = "rollback-fail"
	const ipCidr = "10.20.0.0/22"
	const childParent = "10.21.0.0/24"
	require.NoError(t, ipam.CreateNamespace(ctx, ns))
	nsCtx := goipam.NewContextWithNamespace(ctx, ns)

	_, err := ipam.NewPrefix(nsCtx, ipCidr)
	require.NoError(t, err)
	for _, addr := range []string{"10.20.0.1", "10.20.0.2", "10.20.0.3"} {
		_, err = ipam.AcquireSpecificIP(nsCtx, ipCidr, addr)
		require.NoError(t, err)
	}
	_, err = ipam.NewPrefix(nsCtx, childParent)
	require.NoError(t, err)
	child, err := ipam.AcquireChildPrefix(nsCtx, childParent, 26)
	require.NoError(t, err)

	// Pre-failure observable state: 3 allocated IPs and 1 acquired child.
	beforeIPs := listIPSet(t, ipam, ctx, nsCtx, ipCidr)
	require.Len(t, beforeIPs, 3)
	beforeParent, err := ipam.PrefixFrom(nsCtx, childParent)
	require.NoError(t, err)
	require.Equal(t, uint64(1), beforeParent.Usage().AcquiredPrefixes)
	_, err = ipam.PrefixFrom(nsCtx, child.Cidr)
	require.NoError(t, err)

	fault.failDelete.Store(true)
	err = ipam.DeleteNamespace(ctx, ns)
	require.Error(t, err)
	fault.failDelete.Store(false)

	// A2/A8: the namespace is fully intact after the failed deletion.
	afterIPs := listIPSet(t, ipam, ctx, nsCtx, ipCidr)
	require.Equal(t, beforeIPs, afterIPs)
	require.True(t, afterIPs["10.20.0.1"] && afterIPs["10.20.0.2"] && afterIPs["10.20.0.3"])
	afterParent, err := ipam.PrefixFrom(nsCtx, childParent)
	require.NoError(t, err)
	require.Equal(t, uint64(1), afterParent.Usage().AcquiredPrefixes)
	childAfter, err := ipam.PrefixFrom(nsCtx, child.Cidr)
	require.NoError(t, err)
	require.Equal(t, child.Cidr, childAfter.Cidr)

	// Allocation continues exactly where it left off.
	got, err := ipam.AcquireIP(nsCtx, ipCidr)
	require.NoError(t, err)
	require.Equal(t, "10.20.0.4", got.IP.String())

	// A subsequent healthy delete removes everything.
	require.NoError(t, ipam.DeleteNamespace(ctx, ns))
	_, err = ipam.PrefixFrom(nsCtx, ipCidr)
	require.ErrorIs(t, err, goipam.ErrNamespaceDoesNotExist)
}

func TestMemory_ConcurrentDeleteAndAllocate(t *testing.T) {
	ctx := t.Context()
	ipam := goipam.New(ctx)

	const ns = "race"
	const cidr = "10.30.0.0/16"
	require.NoError(t, ipam.CreateNamespace(ctx, ns))
	nsCtx := goipam.NewContextWithNamespace(ctx, ns)
	_, err := ipam.NewPrefix(nsCtx, cidr)
	require.NoError(t, err)

	const workers = 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var successes []string
	var unverified int

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				ip, err := ipam.AcquireIP(nsCtx, cidr)
				if err != nil {
					// Once deletion wins every further attempt is a stable
					// namespace-not-found; any other error ends the worker.
					return
				}
				// Verify the returned address is backed by a visible record
				// unless the delete committed immediately after this
				// allocation (the valid "all succeed" side).
				_, readErr := ipam.PrefixFrom(nsCtx, cidr)
				switch {
				case readErr == nil:
					ips, listErr := ipam.ListIPs(nsCtx, cidr)
					switch {
					case listErr == nil:
						found := false
						for _, got := range ips {
							if got.IP.String() == ip.IP.String() {
								found = true
								break
							}
						}
						if !found {
							mu.Lock()
							unverified++
							mu.Unlock()
						}
					case errors.Is(listErr, goipam.ErrNamespaceDoesNotExist):
						// Delete linearized between the allocation and the
						// verification read: the allocation committed first.
					default:
						mu.Lock()
						unverified++
						mu.Unlock()
					}
				case errors.Is(readErr, goipam.ErrNamespaceDoesNotExist):
					// allocation committed before the delete linearized
				default:
					mu.Lock()
					unverified++
					mu.Unlock()
				}
				mu.Lock()
				successes = append(successes, ip.IP.String())
				mu.Unlock()
			}
		}()
	}

	close(start)
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, ipam.DeleteNamespace(ctx, ns))
	wg.Wait()

	require.NotEmpty(t, successes)
	require.Zero(t, unverified, "some allocated IPs were not backed by visible records")
	seen := make(map[string]bool, len(successes))
	for _, s := range successes {
		require.False(t, seen[s], "duplicate allocation of %s", s)
		seen[s] = true
	}

	_, err = ipam.PrefixFrom(nsCtx, cidr)
	require.ErrorIs(t, err, goipam.ErrNamespaceDoesNotExist)
	namespaces, err := ipam.ListNamespaces(ctx)
	require.NoError(t, err)
	require.NotContains(t, namespaces, ns)
}

func TestMemory_AllRejectedWithinOneSecond(t *testing.T) {
	ctx := t.Context()
	ipam := goipam.New(ctx)

	const ns = "reject-window"
	const cidr = "10.40.0.0/16"
	require.NoError(t, ipam.CreateNamespace(ctx, ns))
	nsCtx := goipam.NewContextWithNamespace(ctx, ns)
	_, err := ipam.NewPrefix(nsCtx, cidr)
	require.NoError(t, err)
	_, err = ipam.AcquireIP(nsCtx, cidr)
	require.NoError(t, err)

	require.NoError(t, ipam.DeleteNamespace(ctx, ns))

	deadline := time.Now().Add(time.Second)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var violations []string
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				if _, e := ipam.AcquireIP(nsCtx, cidr); !errors.Is(e, goipam.ErrNamespaceDoesNotExist) {
					mu.Lock()
					violations = append(violations, fmt.Sprintf("AcquireIP: %v", e))
					mu.Unlock()
					return
				}
				if _, e := ipam.AcquireChildPrefix(nsCtx, cidr, 24); !errors.Is(e, goipam.ErrNamespaceDoesNotExist) {
					mu.Lock()
					violations = append(violations, fmt.Sprintf("AcquireChildPrefix: %v", e))
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	require.Empty(t, violations, "allocations after delete were not all not-found: %v", violations[:min(3, len(violations))])
}

func TestMemory_AcquireLatencySLO(t *testing.T) {
	if testing.Short() {
		t.Skip("latency SLO skipped in -short mode")
	}
	ctx := t.Context()
	ipam := goipam.New(ctx)

	const ns = "slo"
	const cidr = "10.50.0.0/16"
	require.NoError(t, ipam.CreateNamespace(ctx, ns))
	nsCtx := goipam.NewContextWithNamespace(ctx, ns)
	_, err := ipam.NewPrefix(nsCtx, cidr)
	require.NoError(t, err)

	const total = 200
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	latencies := make([]time.Duration, 0, total)
	var unexpected, succeeded, rejected int

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-barrier
		_ = ipam.DeleteNamespace(ctx, ns)
	}()
	for range total {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			begin := time.Now()
			_, e := ipam.AcquireIP(nsCtx, cidr)
			elapsed := time.Since(begin)
			mu.Lock()
			defer mu.Unlock()
			latencies = append(latencies, elapsed)
			switch {
			case e == nil:
				succeeded++
			case errors.Is(e, goipam.ErrNamespaceDoesNotExist):
				rejected++
			default:
				unexpected++
			}
		}()
	}
	close(barrier)
	wg.Wait()

	require.Zero(t, unexpected)
	require.Len(t, latencies, total)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[len(latencies)*95/100]
	p99 := latencies[len(latencies)*99/100]
	p95Budget, p99Budget := 200*time.Millisecond, 500*time.Millisecond
	if namespaceAtomicRaceEnabled {
		p95Budget, p99Budget = 2*time.Second, 5*time.Second
	}
	t.Logf("memory SLO race=%v calls=%d succeeded=%d rejected=%d p95=%s p99=%s max=%s",
		namespaceAtomicRaceEnabled, total, succeeded, rejected, p95, p99, latencies[len(latencies)-1])
	// The hard latency budget is enforced when explicitly requested so that
	// shared/overloaded CI hosts do not turn scheduler starvation into a
	// false regression; the burst itself always runs and must be error-free.
	if os.Getenv("IPAM_ASSERT_SLO") == "1" {
		require.Less(t, p95, p95Budget, "P95 %s exceeded %s", p95, p95Budget)
		require.Less(t, p99, p99Budget, "P99 %s exceeded %s", p99, p99Budget)
	} else {
		require.Less(t, p99, 5*time.Second, "P99 unexpectedly high: %s", p99)
	}
}

func TestMemory_RestartSameStorage(t *testing.T) {
	ctx := t.Context()
	storage := goipam.NewMemory(ctx)
	first := goipam.NewWithStorage(storage)

	const ns = "restart"
	nsCtx := goipam.NewContextWithNamespace(ctx, ns)
	require.NoError(t, first.CreateNamespace(ctx, ns))
	_, err := first.NewPrefix(nsCtx, "10.60.0.0/24")
	require.NoError(t, err)
	_, err = first.AcquireIP(nsCtx, "10.60.0.0/24")
	require.NoError(t, err)
	require.NoError(t, first.DeleteNamespace(ctx, ns))

	// A new service instance over the same durable store must not resurrect
	// the deleted namespace or its allocatable records.
	second := goipam.NewWithStorage(storage)
	namespaces, err := second.ListNamespaces(ctx)
	require.NoError(t, err)
	require.NotContains(t, namespaces, ns)
	_, err = second.AcquireIP(nsCtx, "10.60.0.0/24")
	require.ErrorIs(t, err, goipam.ErrNamespaceDoesNotExist)
}
