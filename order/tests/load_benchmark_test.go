package tests

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/rasadov/EcommerceAPI/order/internal"
	"github.com/rasadov/EcommerceAPI/order/models"
)

// BenchmarkConcurrentMixedLoad models the 200 concurrent mixed order/callback
// workload: readers query orders while writers drive payment callbacks that
// enqueue outbox events. It reports per-query latency so P95/P99 can be
// reasoned about against the service latency budgets.
func BenchmarkConcurrentMixedLoad(b *testing.B) {
	db := setupBenchmarkDB(b)
	repo, err := internal.NewPostgresRepository(db)
	if err != nil {
		b.Fatal(err)
	}
	defer repo.Close()

	ctx := context.Background()

	// Seed a pool of accounts with orders so reads hit real data.
	const accounts = 200
	for i := 0; i < accounts; i++ {
		order := createSampleOrder(uint64(i + 1))
		if err := repo.PutOrder(ctx, order); err != nil {
			b.Fatal(err)
		}
	}

	const concurrency = 200
	var wg sync.WaitGroup
	latencies := make([][]time.Duration, concurrency)

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		for w := 0; w < concurrency; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				accountID := uint64((worker % accounts) + 1)
				local := make([]time.Duration, 0, 8)

				// 80% reads, 20% payment-status writes to mirror a mixed
				// order/callback traffic profile.
				for step := 0; step < 5; step++ {
					start := time.Now()
					if step == 4 {
						_, _ = repo.UpdateOrderPaymentStatus(ctx, uint64(worker+1), models.PaymentStatusPaid)
					} else {
						_, _ = repo.GetOrdersForAccount(ctx, accountID)
					}
					local = append(local, time.Since(start))
				}
				latencies[worker] = local
			}(w)
		}
		wg.Wait()
	}
	b.StopTimer()

	var all []time.Duration
	for _, l := range latencies {
		all = append(all, l...)
	}
	if len(all) == 0 {
		return
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	percentile := func(p float64) time.Duration {
		idx := int(float64(len(all)-1) * p)
		return all[idx]
	}
	b.ReportMetric(float64(percentile(0.5).Microseconds()), "p50µs/op")
	b.ReportMetric(float64(percentile(0.95).Microseconds()), "p95µs/op")
	b.ReportMetric(float64(percentile(0.99).Microseconds()), "p99µs/op")
}

// BenchmarkGetOrdersForAccount isolates the hot read path.
func BenchmarkGetOrdersForAccount(b *testing.B) {
	db := setupBenchmarkDB(b)
	repo, err := internal.NewPostgresRepository(db)
	if err != nil {
		b.Fatal(err)
	}
	defer repo.Close()

	ctx := context.Background()
	for i := 0; i < 50; i++ {
		if err := repo.PutOrder(ctx, createSampleOrder(1)); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		orders, err := repo.GetOrdersForAccount(ctx, 1)
		if err != nil {
			b.Fatal(err)
		}
		if len(orders) == 0 {
			b.Fatal("expected seeded orders")
		}
	}
}

func BenchmarkPostOrderEndToEnd(b *testing.B) {
	db := setupBenchmarkDB(b)
	repo, err := internal.NewPostgresRepository(db)
	if err != nil {
		b.Fatal(err)
	}
	defer repo.Close()

	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		order := &models.Order{
			AccountID:     uint64(i + 1),
			TotalPrice:    float64(i) * 10.5,
			CreatedAt:     time.Now().UTC(),
			PaymentStatus: models.PaymentStatusPending,
			Products: []*models.OrderedProduct{{
				ID:       fmt.Sprintf("product-%d", i),
				Quantity: 1,
			}},
		}
		if err := repo.PutOrder(ctx, order); err != nil {
			b.Fatal(err)
		}
	}
}
