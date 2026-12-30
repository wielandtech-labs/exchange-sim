package engine

import (
	"context"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const defaultOutputBufSize = 16384

// RequestType identifies the kind of an OrderRequest.
type RequestType uint8

// Request types.
const (
	NewOrder    RequestType = 1
	CancelOrder RequestType = 2

	// snapshotRequest reads the book from the goroutine that owns it.
	snapshotRequest RequestType = 3
)

// OrderRequest wraps an inbound order or cancel for the matcher's inbox.
type OrderRequest struct {
	Type    RequestType // NewOrder or CancelOrder
	Order   *Order      // For NewOrder
	OrderID uint64      // For CancelOrder

	depth int            // For snapshotRequest
	reply chan<- outcome // Optional; must be buffered so the matcher never waits
}

// outcome is the matcher's answer to a request that asked for one.
type outcome struct {
	snapshot BookSnapshot
	err      error
}

// Matcher owns a single OrderBook and processes requests sequentially on one
// goroutine. Its methods are safe for concurrent use.
type Matcher struct {
	book    *OrderBook
	inbox   chan OrderRequest
	done    chan struct{} // Closed once the matcher has fully stopped
	metrics *matcherMetrics
	log     *slog.Logger

	launch    sync.Once // First of Start and Stop wins
	closeOnce sync.Once
	stopping  atomic.Bool
	inflight  atomic.Int64 // Submits that may still send to inbox
}

// NewMatcher creates a matcher for symbol. Call Start to begin processing.
// A nil reg disables metric export.
func NewMatcher(symbol string, inboxSize int, reg prometheus.Registerer) *Matcher {
	return newMatcher(symbol, inboxSize, defaultOutputBufSize, OverflowBlock, reg, slog.Default())
}

func newMatcher(symbol string, inboxSize, outputBufSize int, policy OverflowPolicy, reg prometheus.Registerer, log *slog.Logger) *Matcher {
	book := NewOrderBook(symbol, outputBufSize)
	book.out.policy = policy
	inbox := make(chan OrderRequest, inboxSize)
	return &Matcher{
		book:    book,
		inbox:   inbox,
		done:    make(chan struct{}),
		metrics: newMatcherMetrics(symbol, reg, func() int { return len(inbox) }),
		log:     log.With("symbol", symbol),
	}
}

// Start launches the matching goroutine and returns immediately. Canceling ctx
// stops it abruptly: queued requests are discarded and blocked output sends are
// released. Use Stop for a graceful shutdown.
func (m *Matcher) Start(ctx context.Context) {
	m.launch.Do(func() {
		m.book.out.abort = ctx.Done()
		go m.run(ctx)
	})
}

// run logs only when it starts and ends. Individual orders are traced by the API,
// so that logging can never slow matching down.
func (m *Matcher) run(ctx context.Context) {
	m.log.Debug("matcher started", "inbox_size", cap(m.inbox))
	defer m.finish()
	defer context.AfterFunc(ctx, m.closeInbox)()

	for req := range m.inbox {
		select {
		case <-ctx.Done():
			m.log.Warn("matcher aborted", "discarded_requests", len(m.inbox)+1)
			return
		default:
		}
		m.process(req)
	}
	m.log.Debug("matcher stopped", "trades", m.book.tradeSeq, "resting_orders", len(m.book.orders))
}

func (m *Matcher) process(req OrderRequest) {
	var res outcome
	// The book shares this clock reading, so timing a request adds only one more.
	start := time.Now()
	switch req.Type {
	case NewOrder:
		// Read before add, which may recycle the order.
		side, typ := req.Order.Side, req.Order.Type
		var status OrderStatus
		status, res.err = m.book.add(req.Order, start.UnixNano())
		m.metrics.observeLatency(time.Since(start))
		m.metrics.countOrder(side, typ, status)
	case CancelOrder:
		res.err = m.book.cancel(req.OrderID, start.UnixNano())
		m.metrics.observeLatency(time.Since(start))
	case snapshotRequest:
		res.snapshot = m.book.Snapshot(req.depth)
	}
	if req.reply != nil {
		req.reply <- res
	}
	// Publishing whenever the inbox is empty keeps scrapes exact while the matcher
	// is idle. Under load, the cost is spread over many requests.
	m.metrics.unpublished++
	if m.metrics.unpublished >= publishEvery || len(m.inbox) == 0 {
		m.metrics.publish(m.book)
	}
}

// finish runs once, after the last event has been emitted.
func (m *Matcher) finish() {
	m.metrics.publish(m.book) // An aborted run can leave some unpublished.
	close(m.book.Trades)
	close(m.book.ExecRpts)
	close(m.book.L2Updates)
	close(m.done)
}

// Submit queues a request without blocking. It returns ErrBackpressure if the
// inbox is full and ErrStopped after shutdown has begun. On success the matcher
// owns req.Order; on error the caller keeps it.
func (m *Matcher) Submit(req OrderRequest) error {
	if (req.Type != NewOrder || req.Order == nil) && req.Type != CancelOrder {
		return ErrInvalidRequest
	}
	return m.enqueue(req)
}

func (m *Matcher) enqueue(req OrderRequest) error {
	// Announcing the send before checking stopping guarantees that closeInbox
	// either sees it in flight and waits, or has already made it bail out here.
	m.inflight.Add(1)
	defer m.inflight.Add(-1)
	if m.stopping.Load() {
		return ErrStopped
	}
	select {
	case m.inbox <- req:
		return nil
	default:
		return ErrBackpressure
	}
}

// call queues a request and waits for the matcher to process it.
func (m *Matcher) call(req OrderRequest) (BookSnapshot, error) {
	reply := make(chan outcome, 1)
	req.reply = reply
	if err := m.enqueue(req); err != nil {
		return BookSnapshot{}, err
	}
	select {
	case res := <-reply:
		return res.snapshot, res.err
	case <-m.done:
	}
	// The matcher may have replied just before stopping.
	select {
	case res := <-reply:
		return res.snapshot, res.err
	default:
		return BookSnapshot{}, ErrStopped
	}
}

// closeInbox refuses new requests and then closes the inbox, which ends run
// after it has worked through what is already queued.
func (m *Matcher) closeInbox() {
	m.closeOnce.Do(func() {
		m.stopping.Store(true)
		// Submits never block, so this wait is momentary.
		for m.inflight.Load() != 0 {
			runtime.Gosched()
		}
		close(m.inbox)
	})
}

// Stop refuses new requests, processes everything already queued, closes the
// output channels and returns. Under OverflowBlock the outputs must still be
// drained while it runs; canceling the Start context releases it otherwise.
func (m *Matcher) Stop() {
	m.launch.Do(m.finish) // Never started: there is no goroutine to do this.
	m.closeInbox()
	<-m.done
}
