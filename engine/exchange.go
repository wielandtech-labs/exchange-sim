package engine

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

const defaultInboxSize = 65536

// IDGenerator hands out unique, increasing, non-zero IDs.
type IDGenerator struct {
	last atomic.Uint64
}

// Next returns the next ID, starting at 1.
func (g *IDGenerator) Next() uint64 { return g.last.Add(1) }

// ExchangeConfig configures an Exchange. Zero values select the defaults.
type ExchangeConfig struct {
	InboxSize     int            // Per-symbol channel buffer (default: 65536)
	OutputBufSize int            // Per-symbol output channel buffer (default: 16384)
	Symbols       []string       // Used when NewExchange is given no symbols
	Overflow      OverflowPolicy // What to do when outputs are full (default: OverflowBlock)

	Registerer prometheus.Registerer // Metrics destination; nil disables export
	Logger     *slog.Logger          // Default: slog.Default()
}

// Exchange manages multiple Matchers (one per symbol) and routes orders.
// Its methods are safe for concurrent use.
type Exchange struct {
	// Both are fixed at construction, so routing reads them without locking.
	matchers map[string]*Matcher
	symbols  []string

	trades   chan Trade // Merged output from all matchers
	execRpts chan ExecutionReport
	l2       chan L2Update

	idGen   *IDGenerator
	launch  sync.Once // First of Start and Stop wins
	started atomic.Bool
	done    chan struct{} // Closed once the merged outputs are closed
}

// NewExchange creates an exchange with one matcher per distinct symbol.
func NewExchange(symbols []string, cfg ExchangeConfig) *Exchange {
	if len(symbols) == 0 {
		symbols = cfg.Symbols
	}
	if cfg.InboxSize <= 0 {
		cfg.InboxSize = defaultInboxSize
	}
	if cfg.OutputBufSize <= 0 {
		cfg.OutputBufSize = defaultOutputBufSize
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	e := &Exchange{
		matchers: make(map[string]*Matcher, len(symbols)),
		trades:   make(chan Trade, cfg.OutputBufSize),
		execRpts: make(chan ExecutionReport, cfg.OutputBufSize),
		l2:       make(chan L2Update, cfg.OutputBufSize),
		idGen:    &IDGenerator{},
		done:     make(chan struct{}),
	}
	for _, s := range symbols {
		if _, dup := e.matchers[s]; dup {
			continue
		}
		e.matchers[s] = newMatcher(s, cfg.InboxSize, cfg.OutputBufSize, cfg.Overflow, cfg.Registerer, cfg.Logger)
		e.symbols = append(e.symbols, s)
	}
	return e
}

// Start launches every matcher and returns immediately. Canceling ctx stops the
// exchange abruptly, discarding queued work; use Stop for a graceful shutdown.
func (e *Exchange) Start(ctx context.Context) {
	e.launch.Do(func() {
		for _, m := range e.matchers {
			m.Start(ctx)
		}
		e.mergeOutputs()
		e.started.Store(true)
	})
}

// mergeOutputs forwards every matcher's outputs to the merged channels and
// closes those once all matchers have stopped.
func (e *Exchange) mergeOutputs() {
	var wg sync.WaitGroup
	for _, m := range e.matchers {
		wg.Add(3)
		go forward(&wg, &m.book.out, m.book.Trades, e.trades)
		go forward(&wg, &m.book.out, m.book.ExecRpts, e.execRpts)
		go forward(&wg, &m.book.out, m.book.L2Updates, e.l2)
	}
	go func() {
		wg.Wait()
		close(e.trades)
		close(e.execRpts)
		close(e.l2)
		close(e.done)
	}()
}

func forward[T any](wg *sync.WaitGroup, out *emitter, src <-chan T, dst chan<- T) {
	defer wg.Done()
	for v := range src {
		emit(out, dst, v)
	}
}

func (e *Exchange) matcher(symbol string) (*Matcher, error) {
	m, ok := e.matchers[symbol]
	if !ok {
		return nil, ErrUnknownSymbol
	}
	if !e.started.Load() {
		return nil, ErrNotStarted
	}
	return m, nil
}

// SubmitOrder validates an order, assigns it an ID and queues it for matching.
// It does not wait for the match: outcomes that depend on the book, such as a
// FOK rejection, arrive as execution reports. price is ignored for Market orders.
func (e *Exchange) SubmitOrder(symbol string, side Side, typ OrderType, price, qty int64) (uint64, error) {
	id := e.NextOrderID()
	if err := e.SubmitOrderWithID(id, symbol, side, typ, price, qty); err != nil {
		return 0, err
	}
	return id, nil
}

// NextOrderID reserves an order ID for SubmitOrderWithID.
func (e *Exchange) NextOrderID() uint64 { return e.idGen.Next() }

// SubmitOrderWithID is SubmitOrder for an ID reserved with NextOrderID. Knowing
// the ID up front lets a caller prepare for the order's execution reports, which
// can arrive before this returns. Each ID must be submitted at most once.
func (e *Exchange) SubmitOrderWithID(id uint64, symbol string, side Side, typ OrderType, price, qty int64) error {
	m, err := e.matcher(symbol)
	if err != nil {
		return err
	}
	if err := validateOrder(side, typ, price, qty); err != nil {
		return err
	}

	o := m.book.AcquireOrder()
	o.ID, o.Symbol, o.Side, o.Type, o.Price, o.Qty = id, symbol, side, typ, price, qty
	if err := m.Submit(OrderRequest{Type: NewOrder, Order: o}); err != nil {
		m.book.releaseOrder(o)
		return err
	}
	return nil
}

// CancelOrder cancels a resting order and waits for the result, so that
// ErrOrderNotFound can be returned for unknown or already terminal orders. Like
// any request, it fails with ErrBackpressure if the symbol's inbox is full.
func (e *Exchange) CancelOrder(symbol string, orderID uint64) error {
	m, err := e.matcher(symbol)
	if err != nil {
		return err
	}
	_, err = m.call(OrderRequest{Type: CancelOrder, OrderID: orderID})
	return err
}

// Snapshot returns the top depth levels per side, or every level if depth is
// zero or less. It reflects all orders queued before the call, because it goes
// through the same inbox, and so can also fail with ErrBackpressure.
func (e *Exchange) Snapshot(symbol string, depth int) (BookSnapshot, error) {
	m, err := e.matcher(symbol)
	if err != nil {
		return BookSnapshot{}, err
	}
	return m.call(OrderRequest{Type: snapshotRequest, depth: depth})
}

// Symbols lists the tradable symbols in configuration order.
func (e *Exchange) Symbols() []string { return slices.Clone(e.symbols) }

// Trades returns the merged trade stream. Like ExecReports and L2Updates, it
// preserves order within a symbol, is closed on shutdown, and must be drained
// under OverflowBlock.
func (e *Exchange) Trades() <-chan Trade { return e.trades }

// ExecReports returns the merged execution report stream.
func (e *Exchange) ExecReports() <-chan ExecutionReport { return e.execRpts }

// L2Updates returns the merged price level update stream.
func (e *Exchange) L2Updates() <-chan L2Update { return e.l2 }

// Dropped returns how many output events have been discarded, either by
// OverflowDrop or by canceling the Start context.
func (e *Exchange) Dropped() uint64 {
	var n uint64
	for _, m := range e.matchers {
		n += m.book.out.dropped.Load()
	}
	return n
}

// Stop refuses new requests, processes everything already queued, closes the
// merged outputs and returns. Under OverflowBlock the outputs must still be
// drained while it runs; canceling the Start context releases it otherwise.
func (e *Exchange) Stop() {
	e.launch.Do(e.mergeOutputs) // Never started: just closes the outputs.
	var wg sync.WaitGroup
	for _, m := range e.matchers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.Stop()
		}()
	}
	wg.Wait()
	<-e.done
}
