// Package api exposes an exchange over REST and WebSocket.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/wielandtech-labs/exchange-sim/engine"
	"github.com/wielandtech-labs/exchange-sim/feed"
)

const (
	defaultDepth = 10
	maxDepth     = 1000
	maxBodyBytes = 64 << 10
)

// Config configures a Server. Zero values select the defaults.
type Config struct {
	RateLimitRPS   float64 // Sustained HTTP requests per second per client IP (default: 1000)
	RateLimitBurst int     // Burst size per client IP (default: 100)
	OrderHistory   int     // Finished orders kept for status queries (default: 100000)
	FeedBuffer     int     // Messages queued per market data connection (default: 256)
	OrderBuffer    int     // Messages queued per order connection (default: 4096)

	Metrics    http.Handler          // Serves GET /metrics; nil leaves the route out
	Registerer prometheus.Registerer // Destination of the API's own metrics; nil disables export
	Logger     *slog.Logger          // Default: slog.Default()
}

// Server serves the REST and WebSocket APIs of one exchange.
type Server struct {
	ex      *engine.Exchange
	hub     *feed.Hub
	cfg     Config
	log     *slog.Logger
	metrics *metrics
	orders  *orderStore
	router  http.Handler
	ready   atomic.Bool

	mu     sync.Mutex
	conns  map[*wsConn]struct{}
	closed bool
	connWG sync.WaitGroup
}

// NewServer creates a server. It reports itself as not ready until SetReady.
func NewServer(ex *engine.Exchange, hub *feed.Hub, cfg Config) *Server {
	if cfg.RateLimitRPS <= 0 {
		cfg.RateLimitRPS = 1000
	}
	if cfg.RateLimitBurst <= 0 {
		cfg.RateLimitBurst = 100
	}
	if cfg.OrderHistory <= 0 {
		cfg.OrderHistory = 100_000
	}
	if cfg.FeedBuffer <= 0 {
		cfg.FeedBuffer = 256
	}
	if cfg.OrderBuffer <= 0 {
		// One order can sweep many of a client's resting orders at once, so this
		// takes a bigger burst than the feed does.
		cfg.OrderBuffer = 4096
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &Server{
		ex:      ex,
		hub:     hub,
		cfg:     cfg,
		log:     cfg.Logger,
		metrics: newMetrics(cfg.Registerer),
		orders:  newOrderStore(cfg.OrderHistory),
		conns:   make(map[*wsConn]struct{}),
	}
	s.router = s.routes()
	return s
}

func (s *Server) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(s.observeRequests)
	r.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, &apiError{http.StatusNotFound, "not_found", "no such endpoint"})
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, &apiError{http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed"})
	})

	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	r.Get("/ready", s.handleReady)
	if s.cfg.Metrics != nil {
		r.Method(http.MethodGet, "/metrics", s.cfg.Metrics)
	}

	r.Route("/api/v1", func(r chi.Router) {
		r.Use(newIPLimiter(s.cfg.RateLimitRPS, s.cfg.RateLimitBurst).middleware)
		r.Post("/orders", s.handleSubmit)
		r.Get("/orders/{orderID}", s.handleOrder)
		r.Delete("/orders/{orderID}", s.handleCancel)
		r.Get("/book/{symbol}", s.handleBook)
		r.Get("/symbols", s.handleSymbols)
		r.Get("/trades/{symbol}", s.handleTrades)
		r.Get("/ws/orders", s.handleOrderSocket)
		r.Get("/ws/feed", s.handleFeedSocket)
	})
	return r
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.router.ServeHTTP(w, r) }

// SetReady controls the readiness probe.
func (s *Server) SetReady(ready bool) { s.ready.Store(ready) }

// Run consumes the exchange's execution reports, updating order statuses and
// notifying the connections that own the orders, until the stream is closed. It
// never waits for a client. It must be called exactly once.
func (s *Server) Run() {
	ctx := context.Background()
	for r := range s.ex.ExecReports() {
		if s.log.Enabled(ctx, slog.LevelDebug) {
			s.log.LogAttrs(ctx, slog.LevelDebug, "execution report",
				slog.Uint64("order_id", r.OrderID), slog.String("symbol", r.Symbol),
				slog.String("status", r.Status.String()), slog.Int64("filled_qty", r.FilledQty),
				slog.Int64("remaining_qty", r.Qty), slog.Uint64("trade_id", r.TradeID))
		}
		if owner := s.orders.apply(r); owner != nil {
			owner.Send(encodeReport(r))
		}
	}
}

// apiError is a failure as reported to clients.
type apiError struct {
	status  int
	Code    string `json:"error"`
	Message string `json:"message"`
}

// toAPIError maps engine and feed errors to responses.
func toAPIError(err error) *apiError {
	switch {
	case errors.Is(err, engine.ErrInvalidOrder):
		msg := strings.TrimPrefix(err.Error(), engine.ErrInvalidOrder.Error()+": ")
		return &apiError{http.StatusBadRequest, "invalid_order", msg}
	case errors.Is(err, engine.ErrUnknownSymbol):
		return &apiError{http.StatusNotFound, "unknown_symbol", err.Error()}
	case errors.Is(err, engine.ErrOrderNotFound):
		return &apiError{http.StatusNotFound, "order_not_found", "order does not exist or is no longer live"}
	case errors.Is(err, feed.ErrUnknownChannel):
		return &apiError{http.StatusBadRequest, "unknown_channel", err.Error()}
	case errors.Is(err, engine.ErrBackpressure):
		return &apiError{http.StatusServiceUnavailable, "overloaded", "too many queued requests, try again"}
	default: // Not started, or shutting down.
		return &apiError{http.StatusServiceUnavailable, "unavailable", err.Error()}
	}
}

// orderRequest is a new order as sent by clients, over either transport.
type orderRequest struct {
	Symbol string  `json:"symbol"`
	Side   string  `json:"side"`
	Type   string  `json:"type"`
	Price  *string `json:"price"` // Ignored for market orders
	Qty    int64   `json:"qty"`
}

func (r orderRequest) parse() (order, error) {
	invalid := func(format string, args ...any) (order, error) {
		return order{}, fmt.Errorf("%w: "+format, append([]any{engine.ErrInvalidOrder}, args...)...)
	}
	o := order{symbol: r.Symbol, qty: r.Qty, status: engine.New}
	switch r.Side {
	case "buy":
		o.side = engine.Buy
	case "sell":
		o.side = engine.Sell
	default:
		return invalid("side must be buy or sell")
	}
	switch r.Type {
	case "limit":
		o.typ = engine.Limit
	case "market":
		o.typ = engine.Market
		return o, nil
	case "ioc":
		o.typ = engine.IOC
	case "fok":
		o.typ = engine.FOK
	default:
		return invalid("type must be limit, market, ioc or fok")
	}
	if r.Price == nil {
		return invalid("price required for %s orders", r.Type)
	}
	var err error
	o.price, err = engine.ParsePrice(*r.Price)
	return o, err
}

// submit queues an order whose reports go to owner, which may be nil. The order
// ID in its log entries also appears in the order's execution reports, so that it
// traces an order from entry to completion.
func (s *Server) submit(req orderRequest, owner *wsConn) (order, error) {
	o, err := s.enter(req, owner)
	ctx := context.Background()
	if !s.log.Enabled(ctx, slog.LevelDebug) {
		return o, err
	}
	if err != nil {
		s.log.LogAttrs(ctx, slog.LevelDebug, "order refused",
			slog.String("symbol", req.Symbol), slog.String("reason", err.Error()))
		return o, err
	}
	s.log.LogAttrs(ctx, slog.LevelDebug, "order accepted",
		slog.Uint64("order_id", o.id), slog.String("symbol", o.symbol), slog.String("side", o.side.String()),
		slog.String("type", o.typ.String()), slog.String("price", engine.FormatPrice(o.price)),
		slog.Int64("qty", o.qty))
	return o, nil
}

func (s *Server) enter(req orderRequest, owner *wsConn) (order, error) {
	o, err := req.parse()
	if err != nil {
		return order{}, err
	}
	o.id = s.ex.NextOrderID()
	o.timestamp = time.Now().UnixNano()
	o.owner = owner
	s.orders.add(o)
	if err := s.ex.SubmitOrderWithID(o.id, o.symbol, o.side, o.typ, o.price, o.qty); err != nil {
		s.orders.remove(o.id)
		return order{}, err
	}
	return o, nil
}

type orderResponse struct {
	OrderID   uint64 `json:"order_id"`
	Symbol    string `json:"symbol"`
	Side      string `json:"side"`
	Type      string `json:"type"`
	Price     string `json:"price,omitempty"` // Absent for market orders
	Qty       int64  `json:"qty"`
	Status    string `json:"status"`
	Timestamp string `json:"timestamp"`
}

type orderStatusResponse struct {
	orderResponse
	FilledQty int64  `json:"filled_qty"`
	AvgFillPx string `json:"avg_fill_px,omitempty"` // Absent until the first fill
}

func newOrderResponse(o order) orderResponse {
	resp := orderResponse{
		OrderID:   o.id,
		Symbol:    o.symbol,
		Side:      o.side.String(),
		Type:      o.typ.String(),
		Qty:       o.qty,
		Status:    o.status.String(),
		Timestamp: feed.FormatTime(o.timestamp),
	}
	if o.typ != engine.Market {
		resp.Price = engine.FormatPrice(o.price)
	}
	return resp
}

// handleSubmit acknowledges an order once it is queued. Matching is
// asynchronous, so the status is always "new"; the outcome is available from the
// order status endpoint.
func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var req orderRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&req); err != nil {
		writeError(w, malformed(err))
		return
	}
	o, err := s.submit(req, nil)
	if err != nil {
		apiErr := toAPIError(err)
		if apiErr.Code == "unknown_symbol" {
			apiErr.status = http.StatusBadRequest // The body is wrong, not the URL.
		}
		writeError(w, apiErr)
		return
	}
	writeJSON(w, http.StatusCreated, newOrderResponse(o))
}

func malformed(err error) *apiError {
	return &apiError{http.StatusBadRequest, "invalid_request", "malformed JSON: " + err.Error()}
}

func (s *Server) lookup(r *http.Request) (order, error) {
	id, err := strconv.ParseUint(chi.URLParam(r, "orderID"), 10, 64)
	if err != nil {
		return order{}, engine.ErrOrderNotFound
	}
	o, ok := s.orders.get(id)
	if !ok {
		return order{}, engine.ErrOrderNotFound
	}
	return o, nil
}

func (s *Server) handleOrder(w http.ResponseWriter, r *http.Request) {
	o, err := s.lookup(r)
	if err != nil {
		writeError(w, &apiError{http.StatusNotFound, "order_not_found", "no such order"})
		return
	}
	resp := orderStatusResponse{orderResponse: newOrderResponse(o), FilledQty: o.filledQty}
	if o.filledQty > 0 {
		resp.AvgFillPx = engine.FormatPrice(o.avgFillPx)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	o, err := s.lookup(r)
	if err == nil {
		err = s.ex.CancelOrder(o.symbol, o.id)
	}
	if err != nil {
		writeError(w, toAPIError(err))
		return
	}
	writeJSON(w, http.StatusOK, struct {
		OrderID uint64 `json:"order_id"`
		Symbol  string `json:"symbol"`
		Status  string `json:"status"`
	}{o.id, o.symbol, engine.Canceled.String()})
}

func (s *Server) handleBook(w http.ResponseWriter, r *http.Request) {
	depth := defaultDepth
	if q := r.URL.Query().Get("depth"); q != "" {
		var err error
		if depth, err = strconv.Atoi(q); err != nil || depth < 1 || depth > maxDepth {
			writeError(w, &apiError{http.StatusBadRequest, "invalid_request",
				fmt.Sprintf("depth must be between 1 and %d", maxDepth)})
			return
		}
	}
	snap, err := s.ex.Snapshot(chi.URLParam(r, "symbol"), depth)
	if err != nil {
		writeError(w, toAPIError(err))
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Symbol    string       `json:"symbol"`
		Bids      []feed.Level `json:"bids"`
		Asks      []feed.Level `json:"asks"`
		Timestamp string       `json:"timestamp"`
	}{snap.Symbol, feed.Levels(snap.Bids), feed.Levels(snap.Asks), feed.FormatTime(snap.Timestamp)})
}

func (s *Server) handleSymbols(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string][]string{"symbols": s.ex.Symbols()})
}

type tradeResponse struct {
	TradeID   uint64 `json:"trade_id"`
	Price     string `json:"price"`
	Qty       int64  `json:"qty"`
	Aggressor string `json:"aggressor"`
	Timestamp string `json:"timestamp"`
}

func (s *Server) handleTrades(w http.ResponseWriter, r *http.Request) {
	symbol := chi.URLParam(r, "symbol")
	recent, ok := s.hub.RecentTrades(symbol)
	if !ok {
		writeError(w, toAPIError(engine.ErrUnknownSymbol))
		return
	}
	trades := make([]tradeResponse, len(recent))
	for i, t := range recent {
		trades[i] = tradeResponse{
			TradeID:   t.ID,
			Price:     engine.FormatPrice(t.Price),
			Qty:       t.Qty,
			Aggressor: t.AggressorSide.String(),
			Timestamp: feed.FormatTime(t.Timestamp),
		}
	}
	writeJSON(w, http.StatusOK, struct {
		Symbol string          `json:"symbol"`
		Trades []tradeResponse `json:"trades"` // Newest first
	}{symbol, trades})
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	if !s.ready.Load() {
		writeError(w, &apiError{http.StatusServiceUnavailable, "unavailable", "not ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func writeError(w http.ResponseWriter, e *apiError) {
	if e.status == http.StatusTooManyRequests || e.status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, e.status, e)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // Fails only if the client has gone.
}
