package api

import (
	"bufio"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// WebSocket endpoint names, as used in metrics and logs.
const (
	endpointOrders = "orders"
	endpointFeed   = "feed"
)

type metrics struct {
	httpRequests  *prometheus.CounterVec
	httpDuration  *prometheus.HistogramVec
	wsConnections *prometheus.GaugeVec
	wsMessages    *prometheus.CounterVec
}

// newMetrics registers the API metrics with reg. A nil reg leaves them unexported.
func newMetrics(reg prometheus.Registerer) *metrics {
	auto := promauto.With(reg)
	m := &metrics{
		httpRequests: auto.NewCounterVec(prometheus.CounterOpts{
			Name: "exchange_http_requests_total",
			Help: "HTTP requests, by route pattern. A WebSocket upgrade counts once, with status 101.",
		}, []string{"method", "path", "status"}),
		httpDuration: auto.NewHistogramVec(prometheus.HistogramOpts{
			Name: "exchange_http_duration_seconds",
			Help: "HTTP request latency, by route pattern. Excludes WebSocket connections.",
			// Handlers only touch memory, so the default buckets, from 5ms, are too coarse.
			Buckets: []float64{.00005, .0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1},
		}, []string{"method", "path"}),
		wsConnections: auto.NewGaugeVec(prometheus.GaugeOpts{
			Name: "exchange_ws_connections",
			Help: "Active WebSocket connections.",
		}, []string{"endpoint"}),
		wsMessages: auto.NewCounterVec(prometheus.CounterOpts{
			Name: "exchange_ws_messages_total",
			Help: "WebSocket messages received from (in) and sent to (out) clients.",
		}, []string{"endpoint", "direction"}),
	}
	for _, endpoint := range []string{endpointOrders, endpointFeed} {
		m.socket(endpoint) // Exports zeros before the first connection.
	}
	return m
}

// socketMetrics are the metrics of one WebSocket endpoint.
type socketMetrics struct {
	connections prometheus.Gauge
	in, out     prometheus.Counter
}

func (m *metrics) socket(endpoint string) socketMetrics {
	return socketMetrics{
		connections: m.wsConnections.WithLabelValues(endpoint),
		in:          m.wsMessages.WithLabelValues(endpoint, "in"),
		out:         m.wsMessages.WithLabelValues(endpoint, "out"),
	}
}

// observeRequests measures and logs every HTTP request. Requests are logged at
// debug level, except that server errors are warnings.
func (s *Server) observeRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &responseRecorder{ResponseWriter: w}
		count := func(status int) (method, path string) {
			method, path = methodLabel(r.Method), routePattern(r)
			s.metrics.httpRequests.WithLabelValues(method, path, strconv.Itoa(status)).Inc()
			return method, path
		}
		// The handler of an upgraded request runs for as long as the connection
		// lives, so count the request now and leave the rest to serveSocket.
		rec.onHijack = func() { count(http.StatusSwitchingProtocols) }
		next.ServeHTTP(rec, r)
		if rec.hijacked {
			return
		}
		status := rec.status
		if status == 0 {
			status = http.StatusOK // What net/http sends if a handler writes nothing.
		}
		elapsed := time.Since(start)
		method, path := count(status)
		s.metrics.httpDuration.WithLabelValues(method, path).Observe(elapsed.Seconds())

		level := slog.LevelDebug
		if status >= http.StatusInternalServerError {
			level = slog.LevelWarn
		}
		s.log.LogAttrs(r.Context(), level, "http request",
			slog.String("method", r.Method), slog.String("path", r.URL.Path), slog.Int("status", status),
			durationAttr(elapsed), slog.String("remote", r.RemoteAddr))
	})
}

// durationAttr names its unit, as a bare time.Duration is ambiguous in JSON.
func durationAttr(d time.Duration) slog.Attr {
	return slog.Float64("duration_ms", float64(d.Microseconds())/1000)
}

// routePattern labels a request by the route it matched, such as
// "/api/v1/orders/{orderID}": actual paths would create unbounded series. Call it
// only after routing. Requests refused by the rate limiter are not fully routed
// and share the pattern "/api/v1/*".
func routePattern(r *http.Request) string {
	if p := chi.RouteContext(r.Context()).RoutePattern(); p != "" {
		return p
	}
	return "unmatched"
}

// methodLabel keeps clients from creating series by inventing methods.
func methodLabel(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	default:
		return "other"
	}
}

// responseRecorder remembers the status code of a response.
type responseRecorder struct {
	http.ResponseWriter
	status   int // 0 until the header is written
	hijacked bool
	onHijack func()
}

func (r *responseRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

// Hijack implements http.Hijacker, which WebSocket upgrades need.
func (r *responseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(r.ResponseWriter).Hijack()
	if err == nil {
		r.hijacked = true
		r.onHijack()
	}
	return conn, rw, err
}

// Unwrap supports http.ResponseController.
func (r *responseRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
