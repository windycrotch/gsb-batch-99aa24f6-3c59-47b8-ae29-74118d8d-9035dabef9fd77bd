package inventory

import (
	"context"
	"strings"
	"sync"
)

// ServiceInstance is the account-level resource-controller inventory entry
// used to build the COS (and other service-instance driven) region matrix.
type ServiceInstance struct {
	CRN         string
	ID          string
	Region      string
	ServiceType string
}

// ParseServiceInstanceCRN extracts the matrix fields from an IBM Cloud CRN of
// the form:
//
//	crn:v1:bluemix:public:<service-type>:<region>:a:<account>:<instance-id>::
//
// It returns ok=false for malformed CRNs instead of panicking on an
// out-of-range split index (the behaviour of the original inline parsing).
func ParseServiceInstanceCRN(crn string) (ServiceInstance, bool) {
	parts := strings.Split(crn, ":")
	if len(parts) < 8 {
		return ServiceInstance{}, false
	}
	return ServiceInstance{
		CRN:         crn,
		ServiceType: parts[4],
		Region:      parts[5],
		ID:          parts[7],
	}, true
}

// Catalog is a query-lifecycle-scoped, single-flight account service
// instance list. Get invokes fetch at most once for the lifetime of the
// Catalog; concurrent callers share the same result (or the same error).
//
// A new query lifecycle creates a new Catalog; the plugin's ConnectionCache
// provides cross-query reuse of the successfully fetched matrix.
type Catalog struct {
	mu    sync.Mutex
	call  *catalogCall
	value []ServiceInstance
	err   error
	done  bool
}

type catalogCall struct {
	done chan struct{}
}

// Get returns the catalog, fetching it once via fetch. fetch should already
// include regional/account retry policy; Catalog only deduplicates.
func (c *Catalog) Get(ctx context.Context, fetch func(context.Context) ([]ServiceInstance, error)) ([]ServiceInstance, error) {
	c.mu.Lock()
	if c.done {
		v, err := c.value, c.err
		c.mu.Unlock()
		return v, err
	}
	if c.call != nil {
		call := c.call
		c.mu.Unlock()
		select {
		case <-call.done:
			c.mu.Lock()
			v, err := c.value, c.err
			c.mu.Unlock()
			return v, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &catalogCall{done: make(chan struct{})}
	c.call = call
	c.mu.Unlock()

	instances, err := fetch(ctx)

	c.mu.Lock()
	c.done = true
	c.call = nil
	c.value = instances
	c.err = err
	close(call.done)
	c.mu.Unlock()

	return instances, err
}

// CatalogFetcher is the canonical account-level fetch: it calls the resource
// controller list API with the bounded retry policy and maps responses to
// ServiceInstance values.
func CatalogFetcher(policy Policy, list func(ctx context.Context) (ResourcesLister, error)) func(context.Context) ([]ServiceInstance, error) {
	return func(ctx context.Context) ([]ServiceInstance, error) {
		var lister ResourcesLister
		_, err := Do(ctx, policy, func(ctx context.Context) (CallResult, error) {
			l, e := list(ctx)
			lister = l
			if l != nil {
				return CallResult{StatusCode: l.StatusCode()}, e
			}
			return CallResult{}, e
		}, nil)
		if err != nil {
			return nil, err
		}
		return lister.ServiceInstances(), nil
	}
}

// ResourcesLister is the small surface the catalog needs from the resource
// controller response, keeping the core package testable without importing
// the generated SDK types in every signature.
type ResourcesLister interface {
	StatusCode() int
	ServiceInstances() []ServiceInstance
}
