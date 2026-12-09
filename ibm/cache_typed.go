package ibm

import (
	"context"
	"fmt"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// cachedService returns the connection-scoped cached client for cacheKey,
// creating it once via create on a miss.
//
// Compared with the previous inline pattern
//
//	if cachedData, ok := d.ConnectionCache.Get(ctx, key); ok {
//	    return cachedData.(*ConcreteClient), nil
//	}
//
// this helper never panics on a type assertion: if the cache entry holds a
// value of a different concrete type (for example a half-written or foreign
// entry left by a cancelled/failed query), the poisoned entry is discarded
// and the client is rebuilt. Clients are only stored after successful
// construction, so a cancelled build can never leave a partial client in the
// cache. Successful clients remain safely reusable by later queries.
func cachedService[T any](ctx context.Context, d *plugin.QueryData, cacheKey string, create func(context.Context) (T, error)) (T, error) {
	var zero T

	if d == nil || d.ConnectionCache == nil {
		// Defensive: in normal plugin execution ConnectionCache is always set.
		return create(ctx)
	}

	if raw, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if svc, ok := raw.(T); ok {
			return svc, nil
		}
		plugin.Logger(ctx).Warn(
			"connection cache entry has unexpected type; discarding and recreating client",
			"cache_key", cacheKey,
			"expected_type", fmt.Sprintf("%T", zero),
			"actual_type", fmt.Sprintf("%T", raw),
		)
		d.ConnectionCache.Delete(ctx, cacheKey)
	}

	svc, err := create(ctx)
	if err != nil {
		return zero, err
	}

	if err := d.ConnectionCache.Set(ctx, cacheKey, svc); err != nil {
		// Caching is an optimization; the freshly built client is still
		// returned and usable for this query.
		plugin.Logger(ctx).Warn("failed to cache service client", "cache_key", cacheKey, "error", err)
	}
	return svc, nil
}
