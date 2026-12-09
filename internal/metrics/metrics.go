package metrics

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	ActiveClientConnections = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "pggate_active_client_connections",
		Help: "Current number of active client connections",
	})

	TotalQueries = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "pggate_total_queries_total",
		Help: "Total number of queries handled",
	})

	PrimaryQueries = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "pggate_primary_queries_total",
		Help: "Total number of queries routed to primary",
	})

	ReplicaQueries = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "pggate_replica_queries_total",
		Help: "Total number of queries routed to replicas",
	})

	Errors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pggate_errors_total",
		Help: "Total number of errors by type",
	}, []string{"type"})

	QueryDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pggate_query_duration_seconds",
		Help:    "Query latency in seconds",
		Buckets: prometheus.DefBuckets,
	}, []string{"destination"})

	PoolActiveConnections = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "pggate_pool_active_connections",
		Help: "Current active connections per pool",
	}, []string{"role", "address"})

	PoolIdleConnections = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "pggate_pool_idle_connections",
		Help: "Current idle connections per pool",
	}, []string{"role", "address"})

	PoolGetDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pggate_pool_get_duration_seconds",
		Help:    "Time to acquire a pool connection",
		Buckets: []float64{.0001, .0005, .001, .005, .01, .05, .1, .5, 1},
	}, []string{"role"})

	AuthAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pggate_auth_attempts_total",
		Help: "Authentication attempts",
	}, []string{"status"})

	BackendHealth = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "pggate_backend_healthy",
		Help: "Whether a backend is healthy (1) or not (0)",
	}, []string{"role", "address"})

	// BackendQueries counts queries actually dispatched to a specific backend
	// address (as opposed to routing decisions, which may fall back to a
	// different backend such as the primary). This is the ground-truth series
	// for read/write splitting and failover verification.
	BackendQueries = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pggate_backend_queries_total",
		Help: "Queries actually forwarded to each backend, by role and address",
	}, []string{"role", "address"})

	BytesTransferred = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pggate_bytes_transferred_total",
		Help: "Bytes transferred",
	}, []string{"direction"})

	RateLimitRejections = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "pggate_rate_limit_rejections_total",
		Help: "Number of connections rejected by rate limiter",
	})
)

func init() {
	prometheus.MustRegister(
		ActiveClientConnections,
		TotalQueries,
		PrimaryQueries,
		ReplicaQueries,
		Errors,
		QueryDuration,
		PoolActiveConnections,
		PoolIdleConnections,
		PoolGetDuration,
		AuthAttempts,
		BackendHealth,
		BackendQueries,
		BytesTransferred,
		RateLimitRejections,
	)
}

func IncActiveConnections()    { ActiveClientConnections.Inc() }
func DecActiveConnections()    { ActiveClientConnections.Dec() }
func IncTotalQueries()         { TotalQueries.Inc() }
func IncPrimaryQueries()       { PrimaryQueries.Inc() }
func IncReplicaQueries()       { ReplicaQueries.Inc() }
func IncErrors(errType string) { Errors.WithLabelValues(errType).Inc() }

// IncBackendQuery records a query actually dispatched to the backend with the
// given role/address (the pool the connection came from).
func IncBackendQuery(role, address string) {
	BackendQueries.WithLabelValues(role, address).Inc()
}

// SetBackendHealth initializes/updates the health gauge for one backend.
func SetBackendHealth(role, address string, healthy bool) {
	v := 0.0
	if healthy {
		v = 1
	}
	BackendHealth.WithLabelValues(role, address).Set(v)
}

// BackendStatus is the transport-neutral health view surfaced by the HTTP
// endpoints. The pool package provides values of this shape via a callback to
// avoid an import cycle (pool imports metrics).
type BackendStatus struct {
	Role    string `json:"role"`
	Address string `json:"address"`
	Healthy bool   `json:"healthy"`
}

func ObserveQueryDuration(dest string, d time.Duration) {
	QueryDuration.WithLabelValues(dest).Observe(d.Seconds())
}

type MetricsServer struct {
	server         *http.Server
	ready          bool
	statusProvider func() []BackendStatus
}

func NewMetricsServer(addr string) *MetricsServer {
	ms := &MetricsServer{
		server: &http.Server{
			Addr:    addr,
			Handler: nil, // set below via mux
		},
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())

	// /healthz is liveness: the process is serving HTTP. It intentionally does
	// not depend on backend reachability (a replica outage must not kill the
	// proxy's own liveness).
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	// /readyz is readiness: the proxy can accept and serve sessions. The
	// primary must be reachable (handshake/auth and writes depend on it).
	// Replica state is included truthfully in the JSON body so operators and
	// tests can see exactly which backends are routable. A single replica
	// being down does NOT make the proxy unready because reads fail over to
	// other replicas or the primary.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		statuses := ms.backendStatuses()
		primaryOK := true
		for _, st := range statuses {
			if st.Role == "primary" {
				primaryOK = st.Healthy
			}
		}
		ready := ms.ready && primaryOK
		w.Header().Set("Content-Type", "application/json")
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ready":    ready,
			"backends": statuses,
		})
	})

	// /backends exposes the raw routable-set view as JSON with 200 whenever
	// the server is up (the per-backend flags carry the truth).
	mux.HandleFunc("/backends", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"backends": ms.backendStatuses(),
		})
	})

	ms.server.Handler = mux
	return ms
}

// SetBackendStatusProvider registers the callback that reports current
// backend health (typically PoolManager.BackendStatuses).
func (ms *MetricsServer) SetBackendStatusProvider(fn func() []BackendStatus) {
	ms.statusProvider = fn
}

func (ms *MetricsServer) backendStatuses() []BackendStatus {
	if ms.statusProvider == nil {
		return nil
	}
	return ms.statusProvider()
}

func (ms *MetricsServer) SetReady(ready bool) {
	ms.ready = ready
}

func (ms *MetricsServer) ListenAndServe() error {
	return ms.server.ListenAndServe()
}

func (ms *MetricsServer) Shutdown(ctx context.Context) error {
	return ms.server.Shutdown(ctx)
}
