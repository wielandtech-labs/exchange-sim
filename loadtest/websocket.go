package loadtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"github.com/wielandtech-labs/exchange-sim/engine"
)

// WebSocketTarget is a running exchange server. Requests go over the order entry
// WebSocket, one connection per worker, which the server does not rate limit.
type WebSocketTarget struct {
	api     *url.URL
	metrics string
	client  *http.Client
}

// NewWebSocketTarget returns a target for the server whose API is at apiURL. An
// empty metricsURL leaves trade counts and GC pauses out of the report.
func NewWebSocketTarget(apiURL, metricsURL string) (*WebSocketTarget, error) {
	u, err := url.Parse(apiURL)
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("exchange URL %q must look like http://host:port", apiURL)
	}
	return &WebSocketTarget{api: u, metrics: metricsURL, client: &http.Client{Timeout: 5 * time.Second}}, nil
}

// Name implements Target.
func (t *WebSocketTarget) Name() string { return "WebSocket" }

// Symbols asks the exchange what it trades.
func (t *WebSocketTarget) Symbols(ctx context.Context) ([]string, error) {
	resp, err := get(ctx, t.client, t.api.JoinPath("/api/v1/symbols").String())
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Symbols []string `json:"symbols"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("listing symbols: %w", err)
	}
	return body.Symbols, nil
}

func get(ctx context.Context, client *http.Client, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return resp, nil
}

func (t *WebSocketTarget) stats(ctx context.Context) (*serverStats, error) {
	if t.metrics == "" {
		return nil, nil
	}
	resp, err := get(ctx, t.client, t.metrics)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	return parseStats(resp.Body)
}

func (t *WebSocketTarget) connect(ctx context.Context, _ int, tr *tracker) (session, error) {
	u := *t.api.JoinPath("/api/v1/ws/orders")
	u.Scheme = strings.Replace(u.Scheme, "http", "ws", 1)
	for {
		conn, resp, err := websocket.DefaultDialer.DialContext(ctx, u.String(), nil)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			s := &wsSession{conn: conn, tracker: tr, done: make(chan struct{})}
			go s.read()
			return s, nil
		}
		// Opening a connection does count against the HTTP rate limit.
		if resp == nil || resp.StatusCode != http.StatusTooManyRequests {
			return nil, err
		}
		select {
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
	}
}

type wsSession struct {
	conn    *websocket.Conn
	tracker *tracker
	done    chan struct{} // Closed when read returns
	readErr error         // Set before done is closed
}

type wsRequest struct {
	Action  string `json:"action"`
	Symbol  string `json:"symbol,omitempty"`
	Side    string `json:"side,omitempty"`
	Type    string `json:"type,omitempty"`
	Price   string `json:"price,omitempty"`
	Qty     int64  `json:"qty,omitempty"`
	OrderID uint64 `json:"order_id,omitempty"`
}

func (s *wsSession) send(r request) error {
	msg := wsRequest{Action: "cancel", OrderID: r.orderID}
	if r.kind != cancelOrder {
		msg = wsRequest{
			Action: "new_order", Symbol: r.symbol, Side: r.side.String(), Type: r.kind.orderType().String(), Qty: r.qty,
		}
		if r.kind == limitOrder {
			msg.Price = engine.FormatPrice(r.price)
		}
	}
	if err := s.conn.WriteJSON(msg); err != nil {
		return fmt.Errorf("order connection: %w", err)
	}
	return nil
}

// read delivers reports until the connection ends. It never waits for the
// worker, so receipt times are accurate and the server never sees a slow consumer.
func (s *wsSession) read() {
	defer close(s.done)
	for {
		_, msg, err := s.conn.ReadMessage()
		at := time.Now()
		if err == nil {
			err = s.handle(msg, at)
		}
		if err != nil {
			s.readErr = fmt.Errorf("order connection: %w", err)
			return
		}
	}
}

func (s *wsSession) handle(msg []byte, at time.Time) error {
	var m struct {
		Type    string `json:"type"`
		OrderID uint64 `json:"order_id"`
		Status  string `json:"status"`
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(msg, &m); err != nil {
		return err
	}
	switch m.Type {
	case "exec_report":
		status, err := parseStatus(m.Status)
		if err != nil {
			return err
		}
		s.tracker.report(m.OrderID, status, at)
		return nil
	case "error":
		if m.Error == "order_not_found" && s.tracker.notFound(at) {
			return nil
		}
		return fmt.Errorf("exchange refused a request: %s: %s", m.Error, m.Message)
	default:
		return fmt.Errorf("unexpected message type %q", m.Type)
	}
}

func parseStatus(s string) (engine.OrderStatus, error) {
	for status := engine.New; status <= engine.Rejected; status++ {
		if status.String() == s {
			return status, nil
		}
	}
	return 0, errors.New("unknown order status " + s)
}

func (s *wsSession) failed() <-chan struct{} { return s.done }

func (s *wsSession) err() error { return s.readErr }

func (s *wsSession) close() {
	_ = s.conn.Close()
	<-s.done
}
