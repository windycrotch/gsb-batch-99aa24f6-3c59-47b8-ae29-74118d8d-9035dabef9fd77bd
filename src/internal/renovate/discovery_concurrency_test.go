package renovate

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/config"
	crdManager "renovate-operator/internal/crdManager"

	batchv1 "k8s.io/api/batch/v1"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// concurrencyCountingClient counts discovery Job Create calls at the client
// boundary.
type concurrencyCountingClient struct {
	crclient.Client
	discoveryCreates atomic.Int64
}

func (c *concurrencyCountingClient) Create(ctx context.Context, obj crclient.Object, opts ...crclient.CreateOption) error {
	if job, ok := obj.(*batchv1.Job); ok && job.Labels[api.LabelJobType] == string(crdManager.DiscoveryJobType) {
		c.discoveryCreates.Add(1)
	}
	return c.Client.Create(ctx, obj, opts...)
}

// A7 at the agent layer: concurrent triggers of one RenovateJob serialize on
// the per-job lock and the live/strongly-consistent existence check, so exactly
// one discovery Job is created regardless of fan-out.
func TestConcurrentCreateDiscoveryJobCappedAtOne(t *testing.T) {
	_ = config.InitializeConfigModule([]config.ConfigItemDescription{
		{Key: "JOB_TIMEOUT_SECONDS", Optional: true, Default: "1800"},
	})

	scheme := policyScheme(t)
	cl := &concurrencyCountingClient{Client: fake.NewClientBuilder().WithScheme(scheme).Build()}
	da := NewDiscoveryAgent(scheme, cl, testLogger, nil, nil, gatePolicy())

	job := policyJob("concurrent-cap", "")

	const n = 64
	var wg sync.WaitGroup
	barrier := make(chan struct{})
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			_, err := da.CreateDiscoveryJob(context.Background(), job, DiscoveryJobOptions{})
			errCh <- err
		}()
	}
	close(barrier)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent CreateDiscoveryJob: %v", err)
		}
	}
	if got := cl.discoveryCreates.Load(); got != 1 {
		t.Fatalf("discovery Job creations = %d under %d concurrent triggers, want exactly 1", got, n)
	}
	if jobs := createdJobs(t, cl); len(jobs) != 1 {
		t.Fatalf("tracker holds %d discovery Jobs, want 1", len(jobs))
	}
}
