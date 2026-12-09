package ibm

import (
	"context"
	"fmt"
	"strings"

	"github.com/IBM/go-sdk-core/v5/core"
	"github.com/IBM/platform-services-go-sdk/resourcecontrollerv2"
	"github.com/turbot/steampipe-plugin-ibm/ibm/inventory"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// BuildServiceInstanceList returns a matrix item per service instance in the
// account. Each item carries the instance's actual region (parsed from its
// CRN), service type and full CRN; tables such as ibm_cos_bucket use the
// matrix region instead of a global default region.
//
// The matrix is cached in the connection cache, and the underlying CRN
// catalog has its own cache key and a retry-wrapped fetch. Together they
// guarantee the account-level service instance list is pulled at most once
// per query lifecycle (and reused by repeated queries on the same
// connection). Cache reads are type-safe: a poisoned entry is discarded and
// rebuilt rather than panicking on an unchecked assertion.
func BuildServiceInstanceList(ctx context.Context, d *plugin.QueryData) []map[string]interface{} {
	// cache service instance region matrix
	cacheKey := "ServiceInstanceList"

	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if matrix, ok := cachedData.([]map[string]interface{}); ok {
			return matrix
		}
		plugin.Logger(ctx).Warn("service instance matrix cache entry has unexpected type; rebuilding",
			"cache_key", cacheKey, "actual_type", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}

	// get all the service instances in the account (cached + retried inside)
	serviceInstances, err := listAllServiceInstances(ctx, d)
	if err != nil {
		// GetMatrixItemFunc has no error return in the plugin SDK contract.
		// Fail the query explicitly instead of returning an empty matrix,
		// which would silently drop every service-instance-driven region.
		panic(fmt.Errorf("failed to list account service instances: %w", err))
	}

	matrix := make([]map[string]interface{}, 0, len(serviceInstances))
	for _, instance := range serviceInstances {
		if instance == nil {
			continue
		}
		splitID := strings.Split(*instance, ":")
		if len(splitID) < 8 {
			plugin.Logger(ctx).Warn("skipping service instance with malformed CRN", "crn", *instance)
			continue
		}
		matrix = append(matrix, map[string]interface{}{
			"instance_id":  splitID[7],
			"instance_crn": *instance,
			"region":       splitID[5],
			"service_type": splitID[4],
		})
	}

	// set ServiceInstanceList cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, matrix)

	return matrix
}

// listAllServiceInstances returns the account's service-instance CRNs. The
// raw CRN list is cached under a key distinct from the region matrix; the
// HTTP call uses the request context and the bounded retry policy so a
// throttled/transient resource-controller response is retried locally
// without re-running the region matrix or any other region fetch.
func listAllServiceInstances(ctx context.Context, d *plugin.QueryData) ([]*string, error) {
	// Create Session (cached, type-safe inside resourceControllerService)
	session, err := resourceControllerService(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("listAllServiceInstances", "connection_error", err)
		return nil, err
	}

	serviceCacheKey := "account_service_instance_crns"
	if cachedData, ok := d.ConnectionCache.Get(ctx, serviceCacheKey); ok {
		if crns, ok := cachedData.([]*string); ok {
			return crns, nil
		}
		plugin.Logger(ctx).Warn("service instance CRN cache entry has unexpected type; refetching",
			"cache_key", serviceCacheKey, "actual_type", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, serviceCacheKey)
	}

	opts := &resourcecontrollerv2.ListResourceInstancesOptions{
		Type: core.StringPtr("service_instance"),
	}

	var response *resourcecontrollerv2.ResourceInstancesList
	_, err = inventory.Do(ctx, inventory.PolicyFromEnv(), func(ctx context.Context) (inventory.CallResult, error) {
		result, detailed, callErr := session.ListResourceInstancesWithContext(ctx, opts)
		response = result
		if detailed != nil {
			return inventory.CallResult{
				StatusCode: detailed.StatusCode,
				RetryAfter: inventory.RetryAfterFromHeader(detailed.Headers),
			}, callErr
		}
		return inventory.CallResult{}, callErr
	}, nil)
	if err != nil {
		plugin.Logger(ctx).Error("listAllServiceInstances", "query_error", err)
		return nil, err
	}

	serviceInstanceCRNs := make([]*string, 0, len(response.Resources))
	for i := range response.Resources {
		serviceInstanceCRNs = append(serviceInstanceCRNs, response.Resources[i].CRN)
	}

	// save service instances in cache
	_ = d.ConnectionCache.Set(ctx, serviceCacheKey, serviceInstanceCRNs)

	return serviceInstanceCRNs, nil
}
