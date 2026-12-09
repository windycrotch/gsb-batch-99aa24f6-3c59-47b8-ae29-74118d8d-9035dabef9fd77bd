package inventory

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/IBM/go-sdk-core/v5/core"
	"github.com/IBM/ibm-cos-sdk-go/service/s3"
	"github.com/IBM/platform-services-go-sdk/resourcecontrollerv2"
	"github.com/IBM/vpc-go-sdk/vpcv1"
)

// RowSink receives streamed rows and reports how many more rows the query
// still wants. *plugin.QueryData is adapted to this interface by the table
// hydrates; tests use CollectSink.
type RowSink interface {
	StreamItem(ctx context.Context, item any)
	RowsRemaining(ctx context.Context) int64
}

// CollectSink is a thread-safe RowSink that collects every item. With Limit
// > 0 it mimics a SQL LIMIT and reports zero remaining after Limit items.
type CollectSink struct {
	count atomic.Int64
	Limit int64
	Items []any
}

// StreamItem implements RowSink.
func (s *CollectSink) StreamItem(_ context.Context, item any) {
	s.count.Add(1)
	s.Items = append(s.Items, item)
}

// RowsRemaining implements RowSink.
func (s *CollectSink) RowsRemaining(_ context.Context) int64 {
	n := s.count.Load()
	if s.Limit > 0 {
		if n >= s.Limit {
			return 0
		}
		return s.Limit - n
	}
	return math.MaxInt32
}

// PageStats reports how many pages/items a regional scan consumed and how
// many HTTP attempts the retry layer made.
type PageStats struct {
	Pages    int
	Items    int
	Attempts int
}

// RegionError marks a failure scoped to one region/operation after the retry
// budget was exhausted (or a non-retryable error). It must never be replaced
// by an empty result list.
type RegionError struct {
	Region    string
	Operation string
	Attempts  int
	Err       error
}

func (e *RegionError) Error() string {
	return fmt.Sprintf("ibm cloud inventory: region %q operation %s failed after %d attempt(s): %v",
		e.Region, e.Operation, e.Attempts, e.Err)
}

// Unwrap exposes the underlying error (including ErrRetryExhausted).
func (e *RegionError) Unwrap() error { return e.Err }

// MultiRegionError aggregates regional failures for callers that fan out
// regions themselves. The Steampipe matrix executor surfaces the first
// regional hydrate error and fails the whole query.
type MultiRegionError struct {
	Failures []*RegionError
}

func (e *MultiRegionError) Error() string {
	msg := fmt.Sprintf("ibm cloud inventory: %d region(s) failed", len(e.Failures))
	for _, f := range e.Failures {
		msg += "\n  - " + f.Error()
	}
	return msg
}

// Unwrap returns the first failure so errors.Is/As still reach the root cause.
func (e *MultiRegionError) Unwrap() error {
	if len(e.Failures) == 0 {
		return nil
	}
	return e.Failures[0]
}

// NextStart extracts the pagination `start` token from a VPC collection's
// next-page link href. It is nil-safe and replaces the historical reflection
// based GetNext helper with typed access.
func NextStart(next *vpcv1.VPCCollectionNext) string {
	if next == nil {
		return ""
	}
	return startFromHref(next.Href)
}

// NextStartInstance extracts the pagination token from an Instance
// collection's next-page link (same wire shape as VPC).
func NextStartInstance(next *vpcv1.InstanceCollectionNext) string {
	if next == nil {
		return ""
	}
	return startFromHref(next.Href)
}

func startFromHref(href *string) string {
	if href == nil || *href == "" {
		return ""
	}
	u, err := url.Parse(*href)
	if err != nil {
		return ""
	}
	return u.Query().Get("start")
}

// VPCPageCall performs one ListVpcs page for the given start token. The table
// layer owns building ListVpcsOptions (limit, classic_access filter).
type VPCPageCall func(ctx context.Context, start string) (*vpcv1.VPCCollection, *core.DetailedResponse, error)

// StreamVPCPages lists all VPC pages for one region, retrying each page
// independently. Retries stay inside this region call.
func StreamVPCPages(ctx context.Context, region string, policy Policy, call VPCPageCall, sink RowSink) (PageStats, error) {
	stats := PageStats{}
	start := ""
	for {
		var collection *vpcv1.VPCCollection
		report, err := Do(ctx, policy, func(ctx context.Context) (CallResult, error) {
			result, resp, callErr := call(ctx, start)
			collection = result
			if resp != nil {
				return CallResult{StatusCode: resp.StatusCode, RetryAfter: RetryAfterFromHeader(resp.Headers)}, callErr
			}
			return CallResult{}, callErr
		}, nil)
		stats.Attempts += report.Attempts
		if err != nil {
			return stats, &RegionError{Region: region, Operation: "list_vpcs", Attempts: stats.Attempts, Err: err}
		}
		stats.Pages++

		if collection != nil {
			for i := range collection.Vpcs {
				item := collection.Vpcs[i]
				sink.StreamItem(ctx, item)
				stats.Items++
				if sink.RowsRemaining(ctx) == 0 {
					return stats, nil
				}
			}
			start = NextStart(collection.Next)
		} else {
			start = ""
		}
		if start == "" {
			break
		}
	}
	return stats, nil
}

// InstancePageCall performs one ListInstances page for the given start token.
type InstancePageCall func(ctx context.Context, start string) (*vpcv1.InstanceCollection, *core.DetailedResponse, error)

// StreamInstancePages lists all virtual-server-instance pages for one region,
// retrying each page independently.
func StreamInstancePages(ctx context.Context, region string, policy Policy, call InstancePageCall, sink RowSink) (PageStats, error) {
	stats := PageStats{}
	start := ""
	for {
		var collection *vpcv1.InstanceCollection
		report, err := Do(ctx, policy, func(ctx context.Context) (CallResult, error) {
			result, resp, callErr := call(ctx, start)
			collection = result
			if resp != nil {
				return CallResult{StatusCode: resp.StatusCode, RetryAfter: RetryAfterFromHeader(resp.Headers)}, callErr
			}
			return CallResult{}, callErr
		}, nil)
		stats.Attempts += report.Attempts
		if err != nil {
			return stats, &RegionError{Region: region, Operation: "list_instances", Attempts: stats.Attempts, Err: err}
		}
		stats.Pages++

		if collection != nil {
			for i := range collection.Instances {
				item := collection.Instances[i]
				sink.StreamItem(ctx, item)
				stats.Items++
				if sink.RowsRemaining(ctx) == 0 {
					return stats, nil
				}
			}
			start = NextStartInstance(collection.Next)
		} else {
			start = ""
		}
		if start == "" {
			break
		}
	}
	return stats, nil
}

// COSBucketCall performs one ListBucketsExtended call (the IBM extended
// bucket listing returns the account's buckets with location constraints).
type COSBucketCall func(ctx context.Context) (*s3.ListBucketsExtendedOutput, error)

// StreamCOSBuckets lists COS buckets for one service-instance/region scope
// with retry and context propagation. The historical plugin call did not
// pass a context and did not retry; both are fixed here.
func StreamCOSBuckets(ctx context.Context, region string, policy Policy, call COSBucketCall, sink RowSink) (PageStats, error) {
	stats := PageStats{}
	var output *s3.ListBucketsExtendedOutput
	report, err := Do(ctx, policy, func(ctx context.Context) (CallResult, error) {
		out, callErr := call(ctx)
		output = out
		return CallResult{StatusCode: StatusCodeFromError(callErr), RetryAfter: retryAfterFromAWSError(callErr)}, callErr
	}, nil)
	stats.Attempts += report.Attempts
	if err != nil {
		return stats, &RegionError{Region: region, Operation: "list_cos_buckets", Attempts: stats.Attempts, Err: err}
	}
	stats.Pages = 1
	if output != nil {
		for _, bucket := range output.Buckets {
			sink.StreamItem(ctx, bucket)
			stats.Items++
			if sink.RowsRemaining(ctx) == 0 {
				return stats, nil
			}
		}
	}
	return stats, nil
}

// AccountInstancesCall performs one resource-controller ListResourceInstances
// call.
type AccountInstancesCall func(ctx context.Context) (*resourcecontrollerv2.ResourceInstancesList, *core.DetailedResponse, error)

// ListAccountServiceInstances fetches the account-level service instance
// catalog once per invocation with bounded retry. The matrix/catalog layer is
// responsible for ensuring this happens at most once per query lifecycle.
func ListAccountServiceInstances(ctx context.Context, policy Policy, call AccountInstancesCall) ([]ServiceInstance, *Report, error) {
	var list *resourcecontrollerv2.ResourceInstancesList
	report, err := Do(ctx, policy, func(ctx context.Context) (CallResult, error) {
		result, resp, callErr := call(ctx)
		list = result
		if resp != nil {
			return CallResult{StatusCode: resp.StatusCode, RetryAfter: RetryAfterFromHeader(resp.Headers)}, callErr
		}
		return CallResult{}, callErr
	}, nil)
	if err != nil {
		return nil, report, err
	}
	instances := make([]ServiceInstance, 0, len(list.Resources))
	for i := range list.Resources {
		ri := list.Resources[i]
		if ri.CRN == nil {
			continue
		}
		if si, ok := ParseServiceInstanceCRN(*ri.CRN); ok {
			instances = append(instances, si)
		}
	}
	return instances, report, nil
}

// retryAfterFromAWSError extracts Retry-After from an AWS-style request
// failure returned by the IBM COS SDK (awserr.RequestFailure).
func retryAfterFromAWSError(err error) time.Duration {
	if err == nil {
		return 0
	}
	var failure interface{ Response() *http.Response }
	if errors.As(err, &failure) {
		if resp := failure.Response(); resp != nil && resp.Header != nil {
			return RetryAfterFromHeader(resp.Header)
		}
	}
	return 0
}
