package loadtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/wielandtech-labs/exchange-sim/engine"
)

// workerShift splits an order ID into the worker that owns the order, above, and
// that worker's sequence number, below. Reports find their worker without a lookup.
const workerShift = 40

// EngineTarget is an exchange inside this process. Requests bypass the network
// and serialization, which leaves the inbox, matching and the output channels.
type EngineTarget struct {
	ex       *engine.Exchange
	reg      *prometheus.Registry
	trackers []atomic.Pointer[tracker] // By worker
	drained  sync.WaitGroup
}

// NewEngineTarget starts an exchange for up to workers sessions. Call Close when done.
func NewEngineTarget(symbols []string, workers int) *EngineTarget {
	reg := prometheus.NewRegistry()
	t := &EngineTarget{
		ex: engine.NewExchange(symbols, engine.ExchangeConfig{
			Registerer: reg,
			Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		}),
		reg:      reg,
		trackers: make([]atomic.Pointer[tracker], workers),
	}
	t.drained.Add(3)
	go func() { defer t.drained.Done(); t.deliver() }()
	go func() { defer t.drained.Done(); discard(t.ex.Trades()) }()
	go func() { defer t.drained.Done(); discard(t.ex.L2Updates()) }()
	t.ex.Start(context.Background())
	return t
}

func (t *EngineTarget) deliver() {
	for r := range t.ex.ExecReports() {
		if tr := t.trackers[r.OrderID>>workerShift].Load(); tr != nil {
			tr.report(r.OrderID, r.Status, time.Now())
		}
	}
}

func discard[T any](events <-chan T) {
	for range events { //nolint:revive // Matching stalls unless its outputs are drained.
	}
}

// Close stops the exchange.
func (t *EngineTarget) Close() {
	t.ex.Stop()
	t.drained.Wait()
}

// Name implements Target.
func (t *EngineTarget) Name() string { return "in-process" }

func (t *EngineTarget) connect(_ context.Context, worker int, tr *tracker) (session, error) {
	if worker >= len(t.trackers) {
		return nil, fmt.Errorf("engine target has only %d sessions", len(t.trackers))
	}
	t.trackers[worker].Store(tr)
	return &engineSession{ex: t.ex, tracker: tr, lastID: uint64(worker) << workerShift}, nil
}

func (t *EngineTarget) stats(context.Context) (*serverStats, error) {
	s := &serverStats{}
	families, err := t.reg.Gather()
	if err != nil {
		return nil, err
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			switch f.GetName() {
			case tradesMetric:
				s.trades += int64(m.GetCounter().GetValue())
			case latencyMetric:
				h := m.GetHistogram()
				s.requests += int64(h.GetSampleCount())
				for _, b := range h.GetBucket() {
					s.addBucket(b.GetUpperBound(), int64(b.GetCumulativeCount()))
				}
			}
		}
	}
	gc := debug.GCStats{PauseQuantiles: make([]time.Duration, 2)}
	debug.ReadGCStats(&gc)
	s.gcCount, s.gcTotal, s.gcMax = gc.NumGC, gc.PauseTotal, gc.PauseQuantiles[1]
	return s, nil
}

type engineSession struct {
	ex      *engine.Exchange
	tracker *tracker
	lastID  uint64
}

func (s *engineSession) send(r request) error {
	if r.kind == cancelOrder {
		err := s.ex.CancelOrder(r.symbol, r.orderID)
		if errors.Is(err, engine.ErrOrderNotFound) {
			s.tracker.notFound(time.Now())
			return nil
		}
		return err
	}
	s.lastID++
	return s.ex.SubmitOrderWithID(s.lastID, r.symbol, r.side, r.kind.orderType(), r.price, r.qty)
}

// An in-process session cannot break.
func (s *engineSession) failed() <-chan struct{} { return nil }
func (s *engineSession) err() error              { return nil }
func (s *engineSession) close()                  {}
