package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/wielandtech-labs/exchange-sim/engine"
	"github.com/wielandtech-labs/exchange-sim/feed"
)

const (
	writeWait    = 5 * time.Second  // Limit for one write, and so for closing a stalled client
	pongWait     = 60 * time.Second // A client silent for this long is considered gone
	pingInterval = pongWait * 9 / 10
)

// The zero CheckOrigin refuses browsers on other origins.
var upgrader = websocket.Upgrader{ReadBufferSize: 4096, WriteBufferSize: 4096}

// wsConn is one client connection. The read pump runs on the HTTP handler's
// goroutine and the write pump on its own; only the latter writes to conn.
type wsConn struct {
	conn    *websocket.Conn
	out     chan []byte
	closing chan struct{}
	once    sync.Once
	sent    prometheus.Counter

	// Why the connection closed; written before closing is closed.
	code int
	text string
}

// Send queues a message without blocking. If the buffer is full, the client is
// too slow and gets disconnected. It returns false once the connection is
// closing. It implements feed.Subscriber.
func (c *wsConn) Send(msg []byte) bool {
	select {
	case <-c.closing:
		return false
	default:
	}
	select {
	case c.out <- msg:
		return true
	default:
		c.close(websocket.ClosePolicyViolation, "slow consumer")
		return false
	}
}

func (c *wsConn) sendJSON(v any) {
	msg, err := json.Marshal(v)
	if err != nil {
		panic(err) // Impossible for the plain structs sent here.
	}
	c.Send(msg)
}

// sendError reports a failed request on the connection.
func (c *wsConn) sendError(e *apiError) {
	c.sendJSON(struct {
		Type string `json:"type"`
		*apiError
	}{"error", e})
}

// close asks the write pump to shut the connection down. The first call wins.
func (c *wsConn) close(code int, text string) {
	c.once.Do(func() {
		c.code, c.text = code, text
		close(c.closing)
	})
}

// writePump sends queued messages and pings until the connection closes. Closing
// the underlying connection on return also ends the read pump.
func (c *wsConn) writePump() {
	ping := time.NewTicker(pingInterval)
	defer ping.Stop()
	defer func() { _ = c.conn.Close() }()
	defer c.close(websocket.CloseAbnormalClosure, "") // After a write error, refuses further sends.

	for {
		var err error
		select {
		case <-c.closing:
			_ = c.conn.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(c.code, c.text), time.Now().Add(writeWait))
			return
		case msg := <-c.out:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err = c.conn.WriteMessage(websocket.TextMessage, msg); err == nil {
				c.sent.Inc()
			}
		case <-ping.C:
			err = c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait))
		}
		if err != nil {
			return
		}
	}
}

// readPump passes each incoming message to handle until the connection fails. The
// message is only valid during the call, because its buffer is reused.
func (c *wsConn) readPump(handle func(msg []byte)) {
	c.conn.SetReadLimit(maxBodyBytes)
	extend := func(string) error { return c.conn.SetReadDeadline(time.Now().Add(pongWait)) }
	_ = extend("")
	c.conn.SetPongHandler(extend)
	var buf bytes.Buffer
	for {
		_, r, err := c.conn.NextReader()
		if err != nil {
			return
		}
		buf.Reset()
		if _, err := buf.ReadFrom(r); err != nil {
			return
		}
		_ = extend("")
		handle(buf.Bytes())
	}
}

// serveSocket upgrades the request and serves the connection until it ends.
func (s *Server) serveSocket(w http.ResponseWriter, r *http.Request, endpoint string, buffer int, handle func(*wsConn, []byte)) {
	log := s.log.With("endpoint", endpoint, "remote", r.RemoteAddr)
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Debug("websocket upgrade failed", "error", err)
		return // Upgrade has already replied.
	}
	m := s.metrics.socket(endpoint)
	c := &wsConn{conn: conn, out: make(chan []byte, buffer), closing: make(chan struct{}), sent: m.out}
	if !s.track(c) {
		c.close(websocket.CloseGoingAway, "server shutting down")
		c.writePump()
		return
	}
	defer s.untrack(c)
	m.connections.Inc()
	defer m.connections.Dec()
	log.Info("websocket connected")
	start := time.Now()

	written := make(chan struct{})
	go func() { defer close(written); c.writePump() }()
	c.readPump(func(msg []byte) {
		m.in.Inc()
		handle(c, msg)
	})
	c.close(websocket.CloseNormalClosure, "")
	<-written

	level := slog.LevelInfo
	if c.code == websocket.ClosePolicyViolation {
		level = slog.LevelWarn // The client could not keep up.
	}
	log.Log(context.Background(), level, "websocket disconnected",
		"code", c.code, "reason", c.text, durationAttr(time.Since(start)))
}

// track registers a connection for Close, or reports that it is too late.
func (s *Server) track(c *wsConn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.conns[c] = struct{}{}
	s.connWG.Add(1)
	return true
}

func (s *Server) untrack(c *wsConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.conns, c)
	s.connWG.Done()
}

// Close disconnects every WebSocket client, which http.Server.Shutdown does not
// do, and waits until none can submit any more requests. Call it before
// stopping the exchange.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	for c := range s.conns {
		c.close(websocket.CloseGoingAway, "server shutting down")
	}
	s.mu.Unlock()
	s.connWG.Wait()
}

// handleOrderSocket accepts orders and cancels, and reports on the orders that
// were entered on the same connection. Orders outlive the connection.
func (s *Server) handleOrderSocket(w http.ResponseWriter, r *http.Request) {
	s.serveSocket(w, r, endpointOrders, s.cfg.OrderBuffer, func(c *wsConn, msg []byte) {
		if err := s.handleOrderMessage(c, msg); err != nil {
			c.sendError(err)
		}
	})
}

func (s *Server) handleOrderMessage(c *wsConn, msg []byte) *apiError {
	var req struct {
		Action  string `json:"action"`
		OrderID uint64 `json:"order_id"`
		orderRequest
	}
	if err := json.Unmarshal(msg, &req); err != nil {
		return malformed(err)
	}
	var err error
	switch req.Action {
	case "new_order":
		_, err = s.submit(req.orderRequest, c)
	case "cancel":
		// Only this connection's own orders: the confirmation is an execution
		// report, which goes to the owner. Any order can be canceled over REST.
		o, ok := s.orders.get(req.OrderID)
		if !ok || o.owner != c {
			return &apiError{http.StatusNotFound, "order_not_found", "no such live order on this connection"}
		}
		err = s.ex.CancelOrder(o.symbol, o.id)
	default:
		return &apiError{http.StatusBadRequest, "invalid_request", "action must be new_order or cancel"}
	}
	if err != nil {
		return toAPIError(err)
	}
	return nil
}

// handleFeedSocket streams the market data channels that the client subscribes to.
func (s *Server) handleFeedSocket(w http.ResponseWriter, r *http.Request) {
	var sub *wsConn
	s.serveSocket(w, r, endpointFeed, s.cfg.FeedBuffer, func(c *wsConn, msg []byte) {
		sub = c
		if err := s.handleFeedMessage(c, msg); err != nil {
			c.sendError(err)
		}
	})
	if sub != nil {
		s.hub.Remove(sub)
	}
}

func (s *Server) handleFeedMessage(c *wsConn, msg []byte) *apiError {
	var req struct {
		Action   string   `json:"action"`
		Channels []string `json:"channels"`
	}
	if err := json.Unmarshal(msg, &req); err != nil {
		return malformed(err)
	}
	var err error
	switch req.Action {
	case "subscribe":
		err = s.hub.Subscribe(c, req.Channels)
	case "unsubscribe":
		err = s.hub.Unsubscribe(c, req.Channels)
	default:
		return &apiError{http.StatusBadRequest, "invalid_request", "action must be subscribe or unsubscribe"}
	}
	if err != nil {
		return toAPIError(err)
	}
	return nil
}

// encodeReport builds the JSON by hand, in a single allocation. Reports are the most
// frequent message by far, and json.Marshal made them half of all the garbage.
func encodeReport(r engine.ExecutionReport) []byte {
	var buf [256]byte // On the stack; fits any report, unless the symbol is very long.
	b := buf[:0]
	b = append(b, `{"type":"exec_report","order_id":`...)
	b = strconv.AppendUint(b, r.OrderID, 10)
	b = append(b, `,"symbol":`...)
	b = appendString(b, r.Symbol)
	b = append(b, `,"side":"`...)
	b = append(b, r.Side.String()...)
	b = append(b, `","status":"`...)
	b = append(b, r.Status.String()...)
	b = append(b, `","filled_qty":`...)
	b = strconv.AppendInt(b, r.FilledQty, 10)
	if r.FilledQty > 0 {
		b = append(b, `,"avg_fill_px":"`...)
		b = append(b, engine.FormatPrice(r.AvgFillPx)...)
		b = append(b, '"')
	}
	if r.TradeID != 0 { // From a fill
		b = append(b, `,"trade_id":`...)
		b = strconv.AppendUint(b, r.TradeID, 10)
	}
	b = append(b, `,"timestamp":"`...)
	b = feed.AppendTime(b, r.Timestamp)
	b = append(b, `"}`...)
	return bytes.Clone(b)
}

// appendString appends s as a JSON string.
func appendString(b []byte, s string) []byte {
	for i := range len(s) {
		if c := s[i]; c < ' ' || c > '~' || strings.IndexByte(`"\<>&`, c) >= 0 {
			quoted, err := json.Marshal(s)
			if err != nil {
				panic(err) // Impossible for a string.
			}
			return append(b, quoted...)
		}
	}
	b = append(b, '"')
	b = append(b, s...)
	return append(b, '"')
}
