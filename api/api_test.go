package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wielandtech-labs/exchange-sim/engine"
	"github.com/wielandtech-labs/exchange-sim/feed"
)

type object = map[string]any

type testServer struct {
	t   *testing.T
	srv *Server
	ex  *engine.Exchange
	url string
}

// newTestServer runs a complete exchange behind an HTTP server. Rate limiting is
// out of the way unless cfg sets it.
func newTestServer(t *testing.T, cfg Config) *testServer {
	if cfg.RateLimitRPS == 0 {
		cfg.RateLimitRPS, cfg.RateLimitBurst = 1e6, 1e6
	}
	ex := engine.NewExchange([]string{"AAPL", "MSFT"}, engine.ExchangeConfig{})
	hub := feed.NewHub(ex.Symbols(), cfg.Logger)
	srv := NewServer(ex, hub, cfg)
	var consumers sync.WaitGroup
	consumers.Add(2)
	go func() { defer consumers.Done(); hub.Run(ex.Trades(), ex.L2Updates()) }()
	go func() { defer consumers.Done(); srv.Run() }()
	ex.Start(context.Background())
	srv.SetReady(true)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		srv.Close()
		ts.Close()
		ex.Stop()
		consumers.Wait()
	})
	return &testServer{t: t, srv: srv, ex: ex, url: ts.URL}
}

func (s *testServer) do(method, path, body string) (int, object) {
	s.t.Helper()
	req, err := http.NewRequest(method, s.url+path, strings.NewReader(body))
	require.NoError(s.t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(s.t, err)
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(s.t, err)
	var m object
	require.NoError(s.t, json.Unmarshal(raw, &m), "%s", raw)
	return resp.StatusCode, m
}

func (s *testServer) submit(body string) uint64 {
	s.t.Helper()
	code, m := s.do("POST", "/api/v1/orders", body)
	require.Equal(s.t, http.StatusCreated, code, "%v", m)
	return uint64(m["order_id"].(float64))
}

// awaitStatus polls, since matching is asynchronous.
func (s *testServer) awaitStatus(id uint64, status string) object {
	s.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		code, m := s.do("GET", fmt.Sprintf("/api/v1/orders/%d", id), "")
		require.Equal(s.t, http.StatusOK, code)
		if m["status"] == status {
			return m
		}
		require.True(s.t, time.Now().Before(deadline), "want %s, have %v", status, m)
		time.Sleep(time.Millisecond)
	}
}

type wsClient struct {
	t *testing.T
	*websocket.Conn
}

func (s *testServer) dial(path string) wsClient {
	s.t.Helper()
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.url, "http")+path, nil)
	require.NoError(s.t, err)
	_ = resp.Body.Close()
	s.t.Cleanup(func() { _ = conn.Close() })
	return wsClient{s.t, conn}
}

func (c wsClient) send(msg string) {
	c.t.Helper()
	require.NoError(c.t, c.WriteMessage(websocket.TextMessage, []byte(msg)))
}

func (c wsClient) next() object {
	c.t.Helper()
	require.NoError(c.t, c.SetReadDeadline(time.Now().Add(5*time.Second)))
	var m object
	require.NoError(c.t, c.ReadJSON(&m))
	return m
}

func requireTimestamp(t *testing.T, m object) {
	t.Helper()
	ts, err := time.Parse("2006-01-02T15:04:05.000000Z", m["timestamp"].(string))
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now(), ts, time.Minute)
	delete(m, "timestamp")
}

func TestSubmitOrder(t *testing.T) {
	s := newTestServer(t, Config{})
	code, m := s.do("POST", "/api/v1/orders", `{"symbol":"AAPL","side":"buy","type":"limit","price":"150.25","qty":100}`)
	assert.Equal(t, http.StatusCreated, code)
	requireTimestamp(t, m)
	id := m["order_id"].(float64)
	assert.NotZero(t, id)
	want := object{"order_id": id, "symbol": "AAPL", "side": "buy", "type": "limit",
		"price": "150.2500", "qty": 100.0, "status": "new"}
	assert.Equal(t, want, m)

	s.submit(`{"symbol":"AAPL","side":"sell","type":"ioc","price":"150.00","qty":30}`)
	m = s.awaitStatus(uint64(id), "partially_filled")
	requireTimestamp(t, m)
	want["status"], want["filled_qty"], want["avg_fill_px"] = "partially_filled", 30.0, "150.2500"
	assert.Equal(t, want, m)

	market := s.submit(`{"symbol":"AAPL","side":"sell","type":"market","qty":70}`)
	m = s.awaitStatus(market, "filled")
	assert.NotContains(t, m, "price")
	s.awaitStatus(uint64(id), "filled")

	fok := s.submit(`{"symbol":"AAPL","side":"sell","type":"fok","price":"1","qty":1}`)
	s.awaitStatus(fok, "rejected")
}

func TestCancelOrder(t *testing.T) {
	s := newTestServer(t, Config{})
	id := s.submit(`{"symbol":"MSFT","side":"buy","type":"limit","price":"10","qty":1}`)
	path := fmt.Sprintf("/api/v1/orders/%d", id)
	code, m := s.do("DELETE", path, "")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, object{"order_id": float64(id), "symbol": "MSFT", "status": "canceled"}, m)
	s.awaitStatus(id, "canceled")

	for _, p := range []string{path, "/api/v1/orders/999", "/api/v1/orders/abc"} {
		code, m = s.do("DELETE", p, "")
		assert.Equal(t, http.StatusNotFound, code, p)
		assert.Equal(t, "order_not_found", m["error"], p)
	}
	code, _ = s.do("GET", "/api/v1/orders/999", "")
	assert.Equal(t, http.StatusNotFound, code)
}

func TestBookSnapshot(t *testing.T) {
	s := newTestServer(t, Config{})
	for _, o := range []string{
		`"side":"buy","price":"150.25","qty":300`, `"side":"buy","price":"150.25","qty":200`,
		`"side":"buy","price":"150.24","qty":50`, `"side":"sell","price":"150.26","qty":7`,
	} {
		s.submit(`{"symbol":"AAPL","type":"limit",` + o + `}`)
	}
	level := func(price string, qty, count float64) object {
		return object{"price": price, "qty": qty, "count": count}
	}
	code, m := s.do("GET", "/api/v1/book/AAPL?depth=1", "")
	assert.Equal(t, http.StatusOK, code)
	requireTimestamp(t, m)
	assert.Equal(t, object{"symbol": "AAPL",
		"bids": []any{level("150.2500", 500, 2)}, "asks": []any{level("150.2600", 7, 1)}}, m)

	_, m = s.do("GET", "/api/v1/book/AAPL", "")
	assert.Len(t, m["bids"], 2)
	_, m = s.do("GET", "/api/v1/book/MSFT", "")
	assert.Equal(t, []any{}, m["bids"], "an empty side is [], not null")

	code, _ = s.do("GET", "/api/v1/book/TSLA", "")
	assert.Equal(t, http.StatusNotFound, code)
	for _, depth := range []string{"0", "-1", "x", "1001"} {
		code, _ = s.do("GET", "/api/v1/book/AAPL?depth="+depth, "")
		assert.Equal(t, http.StatusBadRequest, code, depth)
	}
}

func TestSymbolsTradesAndProbes(t *testing.T) {
	s := newTestServer(t, Config{Metrics: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, object{"metrics": true})
	})})
	_, m := s.do("GET", "/api/v1/symbols", "")
	assert.Equal(t, object{"symbols": []any{"AAPL", "MSFT"}}, m)
	_, m = s.do("GET", "/api/v1/trades/AAPL", "")
	assert.Equal(t, object{"symbol": "AAPL", "trades": []any{}}, m)

	s.submit(`{"symbol":"AAPL","side":"sell","type":"limit","price":"5","qty":3}`)
	s.submit(`{"symbol":"AAPL","side":"buy","type":"market","qty":1}`)
	s.submit(`{"symbol":"AAPL","side":"buy","type":"market","qty":2}`)
	var trades []any
	require.Eventually(t, func() bool {
		recent, _ := s.srv.hub.RecentTrades("AAPL")
		return len(recent) == 2
	}, 5*time.Second, time.Millisecond)
	_, m = s.do("GET", "/api/v1/trades/AAPL", "")
	trades = m["trades"].([]any)
	require.Len(t, trades, 2)
	newest := trades[0].(object)
	requireTimestamp(t, newest)
	assert.Equal(t, object{"trade_id": 2.0, "price": "5.0000", "qty": 2.0, "aggressor": "buy"}, newest)
	code, _ := s.do("GET", "/api/v1/trades/TSLA", "")
	assert.Equal(t, http.StatusNotFound, code)

	for path, want := range map[string]int{"/health": 200, "/ready": 200, "/metrics": 200, "/nope": 404} {
		code, _ := s.do("GET", path, "")
		assert.Equal(t, want, code, path)
	}
	code, _ = s.do("PUT", "/api/v1/orders", "")
	assert.Equal(t, http.StatusMethodNotAllowed, code)
	s.srv.SetReady(false)
	code, _ = s.do("GET", "/ready", "")
	assert.Equal(t, http.StatusServiceUnavailable, code)
}

func TestInvalidOrders(t *testing.T) {
	s := newTestServer(t, Config{})
	for name, tc := range map[string]struct{ body, code, message string }{
		"no price":       {`{"symbol":"AAPL","side":"buy","type":"limit","qty":1}`, "invalid_order", "price required for limit orders"},
		"zero price":     {`{"symbol":"AAPL","side":"buy","type":"limit","price":"0","qty":1}`, "invalid_order", "positive price"},
		"negative price": {`{"symbol":"AAPL","side":"buy","type":"limit","price":"-1","qty":1}`, "invalid_order", "not a valid decimal"},
		"precise price":  {`{"symbol":"AAPL","side":"buy","type":"limit","price":"1.23456","qty":1}`, "invalid_order", "1 to 4 digits"},
		"number price":   {`{"symbol":"AAPL","side":"buy","type":"limit","price":1.5,"qty":1}`, "invalid_request", "price"},
		"no qty":         {`{"symbol":"AAPL","side":"buy","type":"market"}`, "invalid_order", "quantity"},
		"fractional qty": {`{"symbol":"AAPL","side":"buy","type":"market","qty":1.5}`, "invalid_request", "qty"},
		"side":           {`{"symbol":"AAPL","side":"hold","type":"market","qty":1}`, "invalid_order", "side"},
		"type":           {`{"symbol":"AAPL","side":"buy","type":"stop","qty":1}`, "invalid_order", "type"},
		"symbol":         {`{"symbol":"TSLA","side":"buy","type":"market","qty":1}`, "unknown_symbol", "unknown symbol"},
		"not JSON":       {`nope`, "invalid_request", "malformed"},
		"empty":          {``, "invalid_request", "malformed"},
		"huge":           {`{"symbol":"` + strings.Repeat("A", maxBodyBytes) + `"}`, "invalid_request", "too large"},
	} {
		t.Run(name, func(t *testing.T) {
			code, m := s.do("POST", "/api/v1/orders", tc.body)
			assert.Equal(t, http.StatusBadRequest, code)
			assert.Equal(t, tc.code, m["error"])
			assert.Contains(t, m["message"], tc.message)
		})
	}
	for i := range s.srv.orders.shards {
		assert.Empty(t, s.srv.orders.shards[i].orders, "refused orders must not be remembered")
	}
}

func TestOrderSocket(t *testing.T) {
	s := newTestServer(t, Config{})
	maker, taker := s.dial("/api/v1/ws/orders"), s.dial("/api/v1/ws/orders")

	maker.send(`{"action":"new_order","symbol":"AAPL","side":"sell","type":"limit","price":"150.25","qty":100}`)
	m := maker.next()
	requireTimestamp(t, m)
	makerID := m["order_id"].(float64)
	assert.Equal(t, object{"type": "exec_report", "order_id": makerID, "symbol": "AAPL", "side": "sell",
		"status": "new", "filled_qty": 0.0}, m)

	taker.send(`{"action":"new_order","symbol":"AAPL","side":"buy","type":"limit","price":"151","qty":40}`)
	assert.Equal(t, "new", taker.next()["status"])
	m = taker.next()
	requireTimestamp(t, m)
	assert.Equal(t, object{"type": "exec_report", "order_id": m["order_id"], "symbol": "AAPL", "side": "buy",
		"status": "filled", "filled_qty": 40.0, "avg_fill_px": "150.2500", "trade_id": 1.0}, m)
	assert.NotEqual(t, makerID, m["order_id"])

	m = maker.next()
	assert.Equal(t, "partially_filled", m["status"])
	assert.Equal(t, makerID, m["order_id"])

	cancel := fmt.Sprintf(`{"action":"cancel","order_id":%.0f}`, makerID)
	taker.send(cancel)
	assert.Equal(t, "order_not_found", taker.next()["error"], "another connection's order")
	maker.send(cancel)
	m = maker.next()
	assert.Equal(t, "canceled", m["status"])
	assert.Equal(t, 40.0, m["filled_qty"])

	for msg, code := range map[string]string{
		`nope`: "invalid_request", `{"action":"dance"}`: "invalid_request", cancel: "order_not_found",
		`{"action":"new_order","symbol":"AAPL","side":"buy","type":"limit","qty":1}`:  "invalid_order",
		`{"action":"new_order","symbol":"TSLA","side":"buy","type":"market","qty":1}`: "unknown_symbol",
	} {
		maker.send(msg)
		m = maker.next()
		assert.Equal(t, "error", m["type"], msg)
		assert.Equal(t, code, m["error"], msg)
		assert.NotEmpty(t, m["message"], msg)
	}
}

// Reports race with submission; none may be lost or reordered.
func TestOrderSocketDeliversEveryReport(t *testing.T) {
	s := newTestServer(t, Config{})
	const clients, orders = 4, 500
	var wg sync.WaitGroup
	for range clients {
		c := s.dial("/api/v1/ws/orders")
		wg.Add(2)
		go func() {
			defer wg.Done()
			for range orders {
				msg := `{"action":"new_order","symbol":"MSFT","side":"buy","type":"ioc","price":"1","qty":1}`
				if !assert.NoError(t, c.WriteMessage(websocket.TextMessage, []byte(msg))) {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			_ = c.SetReadDeadline(time.Now().Add(20 * time.Second))
			for range orders {
				var first, second struct {
					OrderID uint64 `json:"order_id"`
					Status  string
				}
				if !assert.NoError(t, c.ReadJSON(&first)) || !assert.NoError(t, c.ReadJSON(&second)) {
					return
				}
				assert.Equal(t, "new", first.Status)
				assert.Equal(t, "canceled", second.Status)
				assert.Equal(t, first.OrderID, second.OrderID)
			}
		}()
	}
	wg.Wait()
}

func TestOrdersOutliveTheirConnection(t *testing.T) {
	s := newTestServer(t, Config{})
	c := s.dial("/api/v1/ws/orders")
	c.send(`{"action":"new_order","symbol":"AAPL","side":"buy","type":"limit","price":"1","qty":1}`)
	id := uint64(c.next()["order_id"].(float64))
	require.NoError(t, c.Close())
	s.submit(`{"symbol":"AAPL","side":"sell","type":"market","qty":1}`)
	s.awaitStatus(id, "filled")
}

func TestFeedSocket(t *testing.T) {
	s := newTestServer(t, Config{})
	c := s.dial("/api/v1/ws/feed")
	c.send(`{"action":"subscribe","channels":["trades.AAPL","book.AAPL"]}`)
	m := c.next()
	requireTimestamp(t, m)
	assert.Equal(t, object{"type": "book_snapshot", "symbol": "AAPL", "bids": []any{}, "asks": []any{}}, m)

	s.submit(`{"symbol":"AAPL","side":"buy","type":"limit","price":"150.25","qty":300}`)
	m = c.next()
	requireTimestamp(t, m)
	assert.Equal(t, object{"type": "book_update", "symbol": "AAPL", "side": "bid", "price": "150.2500", "qty": 300.0}, m)

	s.submit(`{"symbol":"AAPL","side":"sell","type":"market","qty":50}`)
	got := map[any]object{} // The two streams are independent, so in either order.
	for range 2 {
		m := c.next()
		got[m["type"]] = m
	}
	assert.Equal(t, 250.0, got["book_update"]["qty"])
	assert.Equal(t, "sell", got["trade"]["aggressor"])

	c.send(`{"action":"unsubscribe","channels":["book.AAPL","trades.AAPL"]}`)
	c.send(`{"action":"subscribe","channels":["book.MSFT"]}`)
	assert.Equal(t, "MSFT", c.next()["symbol"]) // The unsubscribe has now taken effect.
	s.submit(`{"symbol":"AAPL","side":"sell","type":"market","qty":50}`)
	for msg, code := range map[string]string{
		`{"action":"subscribe","channels":["book.TSLA"]}`: "unknown_channel",
		`{"action":"dance"}`:                              "invalid_request",
		`nope`:                                            "invalid_request",
	} {
		c.send(msg)
		assert.Equal(t, code, c.next()["error"], msg)
	}
}

func TestRateLimit(t *testing.T) {
	s := newTestServer(t, Config{RateLimitRPS: 0.001, RateLimitBurst: 3})
	for range 3 {
		code, _ := s.do("GET", "/api/v1/symbols", "")
		assert.Equal(t, http.StatusOK, code)
	}
	code, m := s.do("GET", "/api/v1/symbols", "")
	assert.Equal(t, http.StatusTooManyRequests, code)
	assert.Equal(t, "rate_limited", m["error"])
	code, _ = s.do("GET", "/health", "")
	assert.Equal(t, http.StatusOK, code, "probes are exempt")
}

func TestIPLimiter(t *testing.T) {
	l := newIPLimiter(1, 1)
	now := time.Now()
	assert.True(t, l.allow("a", now))
	assert.False(t, l.allow("a", now))
	assert.True(t, l.allow("b", now), "clients have separate buckets")
	assert.True(t, l.allow("a", now.Add(time.Second)), "tokens refill")
	l.allow("c", now.Add(time.Hour))
	assert.Len(t, l.clients, 1, "idle buckets are forgotten")
}

// A client that stops reading must be disconnected without holding up others.
func TestSlowConsumer(t *testing.T) {
	c := &wsConn{out: make(chan []byte, 1), closing: make(chan struct{})}
	assert.True(t, c.Send(nil))
	assert.False(t, c.Send(nil))
	assert.False(t, c.Send(nil))
	assert.Equal(t, websocket.ClosePolicyViolation, c.code)
	assert.Equal(t, "slow consumer", c.text)

	s := newTestServer(t, Config{FeedBuffer: 1})
	stalled := s.dial("/api/v1/ws/feed")
	stalled.send(`{"action":"subscribe","channels":["book.AAPL"]}`)
	stalled.next()
	require.Eventually(t, func() bool {
		for range 200 {
			_, err := s.ex.SubmitOrder("AAPL", engine.Buy, engine.Limit, 10000, 1)
			require.NoError(t, err)
		}
		s.srv.mu.Lock()
		defer s.srv.mu.Unlock()
		return len(s.srv.conns) == 0
	}, 20*time.Second, time.Millisecond)
}

func TestServerClose(t *testing.T) {
	s := newTestServer(t, Config{})
	c := s.dial("/api/v1/ws/feed")
	c.send(`{"action":"subscribe","channels":["book.AAPL"]}`)
	c.next()
	s.srv.Close()
	_, _, err := c.ReadMessage()
	assert.True(t, websocket.IsCloseError(err, websocket.CloseGoingAway), "%v", err)
	_, _, err = s.dial("/api/v1/ws/orders").ReadMessage()
	assert.True(t, websocket.IsCloseError(err, websocket.CloseGoingAway), "%v", err)
}

func TestOrderStoreForgetsOldestTerminal(t *testing.T) {
	s := newOrderStore(2 * orderShards)
	const live = orderShards // All IDs below share one shard.
	s.add(order{id: live})
	for i := uint64(2); i <= 6; i++ {
		s.add(order{id: i * orderShards})
		s.apply(engine.ExecutionReport{OrderID: i * orderShards, Status: engine.Filled})
	}
	var kept []uint64
	for i := uint64(1); i <= 6; i++ {
		if _, ok := s.get(i * orderShards); ok {
			kept = append(kept, i)
		}
	}
	assert.Equal(t, []uint64{1, 5, 6}, kept)
}

// The hand-written encoder must produce exactly what json.Marshal would.
func TestEncodeReport(t *testing.T) {
	type message struct {
		Type      string `json:"type"`
		OrderID   uint64 `json:"order_id"`
		Symbol    string `json:"symbol"`
		Side      string `json:"side"`
		Status    string `json:"status"`
		FilledQty int64  `json:"filled_qty"`
		AvgFillPx string `json:"avg_fill_px,omitempty"`
		TradeID   uint64 `json:"trade_id,omitempty"`
		Timestamp string `json:"timestamp"`
	}
	base := engine.ExecutionReport{OrderID: 7, Symbol: "BTC-USD", Side: engine.Buy, Status: engine.New, Timestamp: 1_700_000_000_123_456_789}
	fill := base
	fill.Side, fill.Status, fill.FilledQty, fill.AvgFillPx, fill.TradeID = engine.Sell, engine.PartiallyFilled, 5, 1_502_500, 9
	largest := engine.ExecutionReport{
		OrderID: math.MaxUint64, Symbol: "SYM", Side: engine.Sell, Status: engine.PartiallyFilled,
		FilledQty: math.MaxInt64, AvgFillPx: math.MaxInt64, TradeID: math.MaxUint64, Timestamp: math.MaxInt64,
	}
	reports := []engine.ExecutionReport{base, fill, largest}
	for _, symbol := range []string{"", `a"b\c`, "<&>", "é\x00\xff\u2028"} {
		r := fill
		r.Symbol = symbol
		reports = append(reports, r)
	}
	for _, r := range reports {
		m := message{
			Type: "exec_report", OrderID: r.OrderID, Symbol: r.Symbol, Side: r.Side.String(), Status: r.Status.String(),
			FilledQty: r.FilledQty, TradeID: r.TradeID, Timestamp: feed.FormatTime(r.Timestamp),
		}
		if r.FilledQty > 0 {
			m.AvgFillPx = engine.FormatPrice(r.AvgFillPx)
		}
		want, err := json.Marshal(m)
		require.NoError(t, err)
		assert.Equal(t, string(want), string(encodeReport(r)))
	}
	assert.LessOrEqual(t, len(encodeReport(largest)), 256, "must fit the encoder's buffer")
}
