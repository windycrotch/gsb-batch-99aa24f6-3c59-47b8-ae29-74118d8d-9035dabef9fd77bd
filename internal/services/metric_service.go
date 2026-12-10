package services

import (
	"net/http"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// MetricService exposes HTTP request metrics and the online room gauge.
//
// The room gauge is backed by an atomic counter that is only mutated on real
// catalog state transitions (a room was created, or a room was actually
// removed). Every Inc/Dec recomputes the gauge from that counter, so repeated
// or overlapping operations can never leave the exposed value drifting away
// from the catalog's real state.
type MetricService interface {
	Register()
	Handler() http.Handler
	IncServerCount()
	DecServerCount()
	ObserveRequestDuration(handler, code, method string, duration float64)
	IncRequestTotal(handler, code, method string)
}

// ServerCountReader is an optional read-only view of the accounted room count.
// It is implemented by the concrete metric service and is handy for tests and
// health checks without scraping Prometheus.
type ServerCountReader interface {
	ServerCount() int64
}

type metricService struct {
	registry        *prometheus.Registry
	requestDuration *prometheus.HistogramVec
	requestTotal    *prometheus.CounterVec
	serverCount     prometheus.Gauge

	// online is the authoritative accounting value for serverCount.
	online atomic.Int64
}

func NewMetricService() MetricService {
	s := &metricService{
		registry: prometheus.NewRegistry(),
		requestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "http_request_duration_seconds",
				Help:    "Histogram of latencies for HTTP requests.",
				Buckets: prometheus.DefBuckets,
			},
			[]string{"handler", "code", "method"},
		),
		requestTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "http_request_total",
				Help: "Total number of HTTP requests made.",
			}, []string{"handler", "code", "method"}),
		serverCount: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "server_count",
			Help: "Count of online game servers.",
		}),
	}
	s.registry.MustRegister(s.requestDuration, s.requestTotal, s.serverCount)
	return s
}

// Register makes the collectors available on the process-wide default
// registry as well. The service's own Handler always serves its private
// registry, which keeps independent wirings (e.g. repeated test scenarios)
// isolated. Mirroring onto the default registry is best effort: duplicate
// registrations from other instances are ignored instead of panicking.
func (s *metricService) Register() {
	for _, collector := range []prometheus.Collector{s.requestDuration, s.requestTotal, s.serverCount} {
		_ = prometheus.Register(collector)
	}
}

func (s *metricService) Handler() http.Handler {
	return promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{})
}

// ServerCount returns the accounted number of rooms.
func (s *metricService) ServerCount() int64 {
	return s.online.Load()
}

func (s *metricService) IncServerCount() {
	current := s.online.Add(1)
	s.serverCount.Set(float64(current))
}

func (s *metricService) DecServerCount() {
	current := s.online.Add(-1)
	s.serverCount.Set(float64(current))
}

func (s *metricService) ObserveRequestDuration(handler, code, method string, duration float64) {
	s.requestDuration.WithLabelValues(handler, code, method).Observe(duration)
}

func (s *metricService) IncRequestTotal(handler, code, method string) {
	s.requestTotal.WithLabelValues(handler, code, method).Inc()
}
