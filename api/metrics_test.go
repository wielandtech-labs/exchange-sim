package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// logBuffer collects JSON log entries. It is safe for concurrent use.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// find returns the entries with the given message.
func (b *logBuffer) find(t *testing.T, msg string) []object {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var found []object
	for _, line := range bytes.Split(bytes.TrimSpace(b.buf.Bytes()), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var entry object
		require.NoError(t, json.Unmarshal(line, &entry), "%s", line)
		if entry["msg"] == msg {
			found = append(found, entry)
		}
	}
	return found
}

func debugLogger() (*slog.Logger, *logBuffer) {
	b := &logBuffer{}
	return slog.New(slog.NewJSONHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug})), b
}

func TestHTTPMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	log, logs := debugLogger()
	s := newTestServer(t, Config{Registerer: reg, Logger: log, RateLimitRPS: 0.001, RateLimitBurst: 5})
	requests := func(method, path, status string) float64 {
		return testutil.ToFloat64(s.srv.metrics.httpRequests.WithLabelValues(method, path, status))
	}
	s.do("GET", "/api/v1/orders/1", "")
	s.do("GET", "/api/v1/orders/2", "")
	s.do("POST", "/api/v1/orders", `{"symbol":"AAPL","side":"buy","type":"limit","price":"1","qty":1}`)
	s.do("BREW", "/health", "")
	s.do("GET", "/nope", "")
	s.dial("/api/v1/ws/feed")
	s.do("GET", "/api/v1/symbols", "")
	s.do("GET", "/api/v1/symbols", "") // Over the limit.
	s.srv.SetReady(false)
	s.do("GET", "/ready", "")

	assert.Equal(t, 2.0, requests("GET", "/api/v1/orders/{orderID}", "404"), "one series per route, not per ID")
	assert.Equal(t, 1.0, requests("POST", "/api/v1/orders", "201"))
	assert.Equal(t, 1.0, requests("GET", "unmatched", "404"))
	assert.Equal(t, 1.0, requests("GET", "/api/v1/ws/feed", "101"), "counted while still connected")
	assert.Equal(t, 1.0, requests("GET", "/api/v1/symbols", "200"))
	assert.Equal(t, 1.0, requests("GET", "/api/v1/*", "429"))
	assert.Equal(t, 1.0, requests("GET", "/ready", "503"))

	families, err := reg.Gather()
	require.NoError(t, err)
	timed := map[string]uint64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			switch f.GetName() {
			case "exchange_http_requests_total":
				assert.NotEqual(t, "BREW", labels["method"])
			case "exchange_http_duration_seconds":
				timed[labels["path"]] += m.GetHistogram().GetSampleCount()
			}
		}
	}
	assert.EqualValues(t, 2, timed["/api/v1/orders/{orderID}"])
	assert.NotContains(t, timed, "/api/v1/ws/feed", "a connection's lifetime is not a request latency")

	levels := map[float64]any{}
	for _, entry := range logs.find(t, "http request") {
		levels[entry["status"].(float64)] = entry["level"]
	}
	assert.Equal(t, "DEBUG", levels[404])
	assert.Equal(t, "WARN", levels[503])
}

func TestWebSocketMetricsAndLogs(t *testing.T) {
	log, logs := debugLogger()
	s := newTestServer(t, Config{Logger: log})
	orders, feed := s.srv.metrics.socket(endpointOrders), s.srv.metrics.socket(endpointFeed)
	c := s.dial("/api/v1/ws/orders")
	c.send(`{"action":"new_order","symbol":"AAPL","side":"buy","type":"ioc","price":"1","qty":1}`)
	id := c.next()["order_id"]
	c.next()
	c.send(`{"action":"new_order","symbol":"TSLA","side":"buy","type":"market","qty":1}`)
	c.next()

	// The client can see a message just before the server has counted it.
	require.Eventually(t, func() bool { return testutil.ToFloat64(orders.out) == 3 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, 2.0, testutil.ToFloat64(orders.in))
	assert.Equal(t, 1.0, testutil.ToFloat64(orders.connections))
	assert.Zero(t, testutil.ToFloat64(feed.connections))
	assert.Zero(t, testutil.ToFloat64(feed.in))

	accepted := logs.find(t, "order accepted")
	require.Len(t, accepted, 1)
	assert.Equal(t, id, accepted[0]["order_id"])
	reports := logs.find(t, "execution report")
	require.Len(t, reports, 2)
	for i, status := range []string{"new", "canceled"} {
		assert.Equal(t, id, reports[i]["order_id"], "the order ID traces an order through the log")
		assert.Equal(t, status, reports[i]["status"])
	}
	assert.Equal(t, "unknown symbol", logs.find(t, "order refused")[0]["reason"])

	require.Len(t, logs.find(t, "websocket connected"), 1)
	require.NoError(t, c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))
	require.Eventually(t, func() bool { return testutil.ToFloat64(orders.connections) == 0 }, 5*time.Second, time.Millisecond)
	closed := logs.find(t, "websocket disconnected")
	require.Len(t, closed, 1)
	assert.Equal(t, "orders", closed[0]["endpoint"])
	assert.Equal(t, "INFO", closed[0]["level"])
}

func TestResponseRecorderKeepsFirstStatus(t *testing.T) {
	for i, write := range []func(http.ResponseWriter){
		func(w http.ResponseWriter) { _, _ = w.Write(nil); w.WriteHeader(500) },
		func(w http.ResponseWriter) { w.WriteHeader(200); w.WriteHeader(500) },
	} {
		rec := &responseRecorder{ResponseWriter: discardResponse{}}
		write(rec)
		assert.Equal(t, http.StatusOK, rec.status, fmt.Sprint(i))
	}
}

type discardResponse struct{}

func (discardResponse) Header() http.Header         { return http.Header{} }
func (discardResponse) Write(b []byte) (int, error) { return len(b), nil }
func (discardResponse) WriteHeader(int)             {}
