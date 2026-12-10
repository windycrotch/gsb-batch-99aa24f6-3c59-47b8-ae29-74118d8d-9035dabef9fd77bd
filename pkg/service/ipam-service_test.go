package service

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	goipam "github.com/metal-stack/go-ipam"
	v1 "github.com/metal-stack/go-ipam/api/v1"
	"github.com/metal-stack/go-ipam/api/v1/apiv1connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIpamService(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewIpamServiceHandler(
		New(log, goipam.New(t.Context())),
	))
	server := httptest.NewUnstartedServer(mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	connectClient := apiv1connect.NewIpamServiceClient(
		server.Client(),
		server.URL,
	)
	grpcClient := apiv1connect.NewIpamServiceClient(
		server.Client(),
		server.URL,
		connect.WithGRPC(),
	)
	clients := []apiv1connect.IpamServiceClient{connectClient, grpcClient}

	t.Run("CreateDeleteGetPrefix", func(t *testing.T) {
		counter := 0
		for _, client := range clients {
			result, err := client.CreatePrefix(t.Context(), &v1.CreatePrefixRequest{
				Cidr: fmt.Sprintf("192.169.%d.0/24", counter),
			})
			require.NoError(t, err)
			assert.Equal(t, result.GetPrefix().GetCidr(), fmt.Sprintf("192.169.%d.0/24", counter))

			getresult, err := client.GetPrefix(t.Context(), &v1.GetPrefixRequest{
				Cidr: fmt.Sprintf("192.169.%d.0/24", counter),
			})
			require.NoError(t, err)
			assert.Equal(t, getresult.GetPrefix().GetCidr(), fmt.Sprintf("192.169.%d.0/24", counter))

			deleteresult, err := client.DeletePrefix(t.Context(), &v1.DeletePrefixRequest{
				Cidr: fmt.Sprintf("192.169.%d.0/24", counter),
			})
			require.NoError(t, err)
			assert.Equal(t, deleteresult.GetPrefix().GetCidr(), fmt.Sprintf("192.169.%d.0/24", counter))

			_, err = client.GetPrefix(t.Context(), &v1.GetPrefixRequest{
				Cidr: fmt.Sprintf("192.169.%d.0/24", counter),
			})
			// FIXME with PrefixFrom returns error refactoring
			// nolint:testifylint
			require.Error(t, err, fmt.Errorf("prefix:'192.169.%d.0/24' not found", counter))

			counter++
		}
	})

	t.Run("AcquireReleaseChildPrefix", func(t *testing.T) {
		counter := 0
		for _, client := range clients {
			result, err := client.CreatePrefix(t.Context(), &v1.CreatePrefixRequest{
				Cidr: fmt.Sprintf("192.167.%d.0/24", counter),
			})
			require.NoError(t, err)
			assert.Equal(t, result.GetPrefix().GetCidr(), fmt.Sprintf("192.167.%d.0/24", counter))

			acquireresult, err := client.AcquireChildPrefix(t.Context(), &v1.AcquireChildPrefixRequest{
				Cidr:   fmt.Sprintf("192.167.%d.0/24", counter),
				Length: 28,
			})
			require.NoError(t, err)
			assert.Equal(t, acquireresult.GetPrefix().GetCidr(), fmt.Sprintf("192.167.%d.0/28", counter))

			releaseresult, err := client.ReleaseChildPrefix(t.Context(), &v1.ReleaseChildPrefixRequest{
				Cidr: acquireresult.GetPrefix().GetCidr(),
			})
			require.NoError(t, err)
			assert.Equal(t, releaseresult.GetPrefix().GetCidr(), acquireresult.GetPrefix().GetCidr())

			counter++
		}
	})

	t.Run("AcquireReleaseIP", func(t *testing.T) {
		counter := 0
		for _, client := range clients {
			result, err := client.CreatePrefix(t.Context(), &v1.CreatePrefixRequest{
				Cidr: fmt.Sprintf("192.166.%d.0/24", counter),
			})
			require.NoError(t, err)
			assert.Equal(t, result.GetPrefix().GetCidr(), fmt.Sprintf("192.166.%d.0/24", counter))

			acquireresult, err := client.AcquireIP(t.Context(), &v1.AcquireIPRequest{
				PrefixCidr: fmt.Sprintf("192.166.%d.0/24", counter),
			})
			require.NoError(t, err)
			assert.Equal(t, acquireresult.GetIp().GetIp(), fmt.Sprintf("192.166.%d.1", counter))

			releaseresult, err := client.ReleaseIP(t.Context(), &v1.ReleaseIPRequest{
				PrefixCidr: fmt.Sprintf("192.166.%d.0/24", counter),
				Ip:         acquireresult.GetIp().GetIp(),
			})
			require.NoError(t, err)
			assert.Equal(t, releaseresult.GetIp().GetIp(), fmt.Sprintf("192.166.%d.1", counter))

			counter++
		}
	})

	t.Run("CreateDeleteGetPrefixNamespaced", func(t *testing.T) {
		counter := 0
		for _, client := range clients {
			namespace := fmt.Sprintf("testns-%d", counter)
			_, err := client.CreateNamespace(t.Context(), &v1.CreateNamespaceRequest{Namespace: namespace})
			require.NoError(t, err)

			result, err := client.CreatePrefix(t.Context(), &v1.CreatePrefixRequest{
				Cidr:      "192.169.0.0/24",
				Namespace: &namespace,
			})
			require.NoError(t, err)
			assert.Equal(t, "192.169.0.0/24", result.GetPrefix().GetCidr())

			getresult, err := client.GetPrefix(t.Context(), &v1.GetPrefixRequest{
				Cidr:      "192.169.0.0/24",
				Namespace: &namespace,
			})
			require.NoError(t, err)
			assert.Equal(t, "192.169.0.0/24", getresult.GetPrefix().GetCidr())

			deleteresult, err := client.DeletePrefix(t.Context(), &v1.DeletePrefixRequest{
				Cidr:      "192.169.0.0/24",
				Namespace: &namespace,
			})
			require.NoError(t, err)
			assert.Equal(t, "192.169.0.0/24", deleteresult.GetPrefix().GetCidr())

			_, err = client.GetPrefix(t.Context(), &v1.GetPrefixRequest{
				Cidr:      "192.169.0.0/24",
				Namespace: &namespace,
			})
			require.Error(t, err, "prefix:'192.169.0.0/24' not found")
			counter++
		}
	})
}

func TestIpamService_ListPrefixesNamespaced(t *testing.T) {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewIpamServiceHandler(
		New(log, goipam.New(t.Context())),
	))
	server := httptest.NewUnstartedServer(mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	client := apiv1connect.NewIpamServiceClient(server.Client(), server.URL)

	ctx := t.Context()

	_, err := client.CreatePrefix(ctx, &v1.CreatePrefixRequest{Cidr: "10.100.0.0/14"})
	require.NoError(t, err)

	namespace := "p1"
	_, err = client.CreateNamespace(ctx, &v1.CreateNamespaceRequest{Namespace: namespace})
	require.NoError(t, err)
	_, err = client.CreatePrefix(ctx, &v1.CreatePrefixRequest{Cidr: "10.100.0.0/22", Namespace: &namespace})
	require.NoError(t, err)

	resp, err := client.ListPrefixes(ctx, &v1.ListPrefixesRequest{Namespace: &namespace})
	require.NoError(t, err)
	require.Len(t, resp.GetPrefixes(), 1)
	assert.Equal(t, "10.100.0.0/22", resp.GetPrefixes()[0].GetCidr())
}

// TestIpamService_DeleteNamespaceAtomicity verifies the Connect surface of the
// namespace deletion contract: deleting a namespace that still holds prefixes
// and allocations succeeds and cascades, and every subsequent allocation /
// repeated delete is reported as CodeNotFound.
func TestIpamService_DeleteNamespaceAtomicity(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewIpamServiceHandler(
		New(log, goipam.New(t.Context())),
	))
	server := httptest.NewUnstartedServer(mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	client := apiv1connect.NewIpamServiceClient(server.Client(), server.URL)
	ctx := t.Context()
	namespace := "deleted-ns"

	_, err := client.CreateNamespace(ctx, &v1.CreateNamespaceRequest{Namespace: namespace})
	require.NoError(t, err)
	_, err = client.CreatePrefix(ctx, &v1.CreatePrefixRequest{
		Cidr:      "172.20.0.0/24",
		Namespace: &namespace,
	})
	require.NoError(t, err)
	acquired, err := client.AcquireIP(ctx, &v1.AcquireIPRequest{
		PrefixCidr: "172.20.0.0/24",
		Namespace:  &namespace,
	})
	require.NoError(t, err)
	require.Equal(t, "172.20.0.1", acquired.GetIp().GetIp())

	// Cascade deletion of a non-empty namespace succeeds.
	_, err = client.DeleteNamespace(ctx, &v1.DeleteNamespaceRequest{Namespace: namespace})
	require.NoError(t, err)

	// All allocation entry points return a clear NotFound.
	_, err = client.AcquireIP(ctx, &v1.AcquireIPRequest{
		PrefixCidr: "172.20.0.0/24",
		Namespace:  &namespace,
	})
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))

	wantedIP := "172.20.0.9"
	_, err = client.AcquireIP(ctx, &v1.AcquireIPRequest{
		PrefixCidr: "172.20.0.0/24",
		Ip:         &wantedIP,
		Namespace:  &namespace,
	})
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))

	_, err = client.AcquireChildPrefix(ctx, &v1.AcquireChildPrefixRequest{
		Cidr:      "172.20.0.0/24",
		Length:    28,
		Namespace: &namespace,
	})
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))

	_, err = client.GetPrefix(ctx, &v1.GetPrefixRequest{
		Cidr:      "172.20.0.0/24",
		Namespace: &namespace,
	})
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))

	// Repeated delete is a stable NotFound.
	_, err = client.DeleteNamespace(ctx, &v1.DeleteNamespaceRequest{Namespace: namespace})
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))

	// The namespace is absent from the listing.
	list, err := client.ListNamespaces(ctx, &v1.ListNamespacesRequest{})
	require.NoError(t, err)
	assert.NotContains(t, list.GetNamespace(), namespace)
}

// TestIpamService_ConcurrentDeleteAndAllocate exercises the HTTP surface under
// a 200-way allocation burst interleaved with a delete; every response must be
// either a valid allocation or a NotFound for the deleted namespace, never an
// internal error or a ghost address.
func TestIpamService_ConcurrentDeleteAndAllocate(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewIpamServiceHandler(
		New(log, goipam.New(t.Context())),
	))
	server := httptest.NewUnstartedServer(mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	client := apiv1connect.NewIpamServiceClient(server.Client(), server.URL)
	ctx := t.Context()
	namespace := "race-http"
	cidr := "172.21.0.0/16"
	ns := namespace
	_, err := client.CreateNamespace(ctx, &v1.CreateNamespaceRequest{Namespace: namespace})
	require.NoError(t, err)
	_, err = client.CreatePrefix(ctx, &v1.CreatePrefixRequest{Cidr: cidr, Namespace: &ns})
	require.NoError(t, err)

	const total = 200
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var ok, notFound, other int
	seenIPs := map[string]bool{}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-barrier
		_, _ = client.DeleteNamespace(ctx, &v1.DeleteNamespaceRequest{Namespace: namespace})
	}()
	for range total {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			resp, e := client.AcquireIP(ctx, &v1.AcquireIPRequest{PrefixCidr: cidr, Namespace: &ns})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case e == nil:
				ok++
				ip := resp.GetIp().GetIp()
				if seenIPs[ip] {
					t.Errorf("duplicate allocated ip %s", ip)
				}
				seenIPs[ip] = true
			case connect.CodeOf(e) == connect.CodeNotFound:
				notFound++
			default:
				other++
				t.Errorf("unexpected AcquireIP error: %v", e)
			}
		}()
	}
	close(barrier)
	wg.Wait()

	require.Zero(t, other)
	require.Equal(t, total, ok+notFound)

	// After the delete, further calls are all NotFound within the window.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, e := client.AcquireIP(ctx, &v1.AcquireIPRequest{PrefixCidr: cidr, Namespace: &ns})
		require.Error(t, e)
		require.Equal(t, connect.CodeNotFound, connect.CodeOf(e))
	}
}
