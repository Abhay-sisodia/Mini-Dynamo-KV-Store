package metrics

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	requestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "requests_total",
			Help: "Total number of HTTP requests.",
		},
		[]string{"op", "method"},
	)
	errorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "errors_total",
			Help: "Total number of HTTP error responses.",
		},
		[]string{"op", "method", "status"},
	)
	requestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "request_duration_seconds",
			Help:    "HTTP request durations in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"op", "method"},
	)
)

// Handler returns the Prometheus metrics handler.
func Handler() http.Handler {
	return promhttp.Handler()
}

// Observe records request metrics.
func Observe(r *http.Request, status int, dur time.Duration) {
	op := opLabel(r.URL.Path)
	method := r.Method
	requestsTotal.WithLabelValues(op, method).Inc()
	requestDuration.WithLabelValues(op, method).Observe(dur.Seconds())
	if status >= 400 {
		errorsTotal.WithLabelValues(op, method, strconv.Itoa(status)).Inc()
	}
}

func opLabel(path string) string {
	switch {
	case path == "/healthz":
		return "healthz"
	case path == "/debug/ring":
		return "debug_ring"
	case path == "/metrics":
		return "metrics"
	case strings.HasPrefix(path, "/v1/kv/"):
		return "kv"
	case path == "/internal/replicate":
		return "internal_replicate"
	case path == "/internal/handoff":
		return "internal_handoff"
	case path == "/internal/keys":
		return "internal_keys"
	case path == "/internal/sync":
		return "internal_sync"
	default:
		return "other"
	}
}
