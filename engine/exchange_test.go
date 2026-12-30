package engine

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// collector drains an exchange's outputs until they close.
type collector struct {
	wg      sync.WaitGroup
	trades  []Trade
	reports []ExecutionReport
	updates []L2Update
}

func collect(ex *Exchange) *collector {
	c := &collector{}
	c.wg.Add(3)
	go drainAll(&c.wg, ex.Trades(), &c.trades)
	go drainAll(&c.wg, ex.ExecReports(), &c.reports)
	go drainAll(&c.wg, ex.L2Updates(), &c.updates)
	return c
}

func drainAll[T any](wg *sync.WaitGroup, ch <-chan T, dst *[]T) {
	defer wg.Done()
	for v := range ch {
		*dst = append(*dst, v)
	}
}

// within fails the test if fn has not returned after a generous timeout.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); fn() }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s timed out", what)
	}
}

// retry repeats fn for as long as the matcher reports backpressure.
func retry(fn func() error) error {
	for {
		err := fn()
		if !errors.Is(err, ErrBackpressure) {
			return err
		}
		time.Sleep(10 * time.Microsecond)
	}
}

func TestMatcherSubmit(t *testing.T) {
	m := NewMatcher(testSymbol, 1, nil)
	require.ErrorIs(t, m.Submit(OrderRequest{Type: NewOrder}), ErrInvalidRequest)
	require.ErrorIs(t, m.Submit(OrderRequest{Type: snapshotRequest}), ErrInvalidRequest)

	// Not started yet, so the one-slot inbox fills up.
	require.NoError(t, m.Submit(OrderRequest{Type: NewOrder, Order: newOrder(limit(1, Buy, 100, 5))}))
	require.ErrorIs(t, m.Submit(OrderRequest{Type: CancelOrder, OrderID: 1}), ErrBackpressure)

	m.Start(context.Background())
	within(t, "Stop", m.Stop)
	within(t, "second Stop", m.Stop)
	require.ErrorIs(t, m.Submit(OrderRequest{Type: CancelOrder, OrderID: 1}), ErrStopped)

	report, ok := <-m.book.ExecRpts
	require.True(t, ok, "queued order must be processed before Stop returns")
	assert.Equal(t, New, report.Status)
	_, ok = <-m.book.ExecRpts
	assert.False(t, ok, "outputs must be closed by Stop")
}

// Every request accepted while racing with Stop must still be processed.
func TestMatcherStopLosesNothing(t *testing.T) {
	for range 50 {
		m := newMatcher(testSymbol, 4096, 4096, OverflowDrop, nil, slog.Default())
		m.Start(context.Background())
		var wg sync.WaitGroup
		accepted := make([]int, 4)
		for w := range accepted {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range 500 {
					o := newOrder(limit(uint64(w*1000+i+1), Buy, 100, 1))
					if m.Submit(OrderRequest{Type: NewOrder, Order: o}) == nil {
						accepted[w]++
					}
				}
			}()
		}
		within(t, "Stop", m.Stop)
		wg.Wait()
		assert.Len(t, m.book.orders, accepted[0]+accepted[1]+accepted[2]+accepted[3])
	}
}

func TestExchangeRouting(t *testing.T) {
	reg := prometheus.NewRegistry()
	ex := NewExchange([]string{"AAPL", "MSFT", "AAPL"}, ExchangeConfig{Registerer: reg})
	assert.Equal(t, []string{"AAPL", "MSFT"}, ex.Symbols())

	_, err := ex.SubmitOrder("AAPL", Buy, Limit, 100, 1)
	require.ErrorIs(t, err, ErrNotStarted)

	ex.Start(context.Background())
	out := collect(ex)

	_, err = ex.SubmitOrder("TSLA", Buy, Limit, 100, 1)
	require.ErrorIs(t, err, ErrUnknownSymbol)
	_, err = ex.SubmitOrder("AAPL", Buy, Limit, 0, 1)
	require.ErrorIs(t, err, ErrInvalidOrder)

	sell, err := ex.SubmitOrder("AAPL", Sell, Limit, 100, 10)
	require.NoError(t, err)
	msft, err := ex.SubmitOrder("MSFT", Buy, Limit, 100, 10) // Must not match AAPL.
	require.NoError(t, err)
	buy, err := ex.SubmitOrder("AAPL", Buy, IOC, 100, 4)
	require.NoError(t, err)

	snap, err := ex.Snapshot("AAPL", 10)
	require.NoError(t, err)
	assert.Equal(t, []L2Entry{{100, 6, 1}}, snap.Asks)
	assert.Empty(t, snap.Bids)

	require.ErrorIs(t, ex.CancelOrder("AAPL", msft), ErrOrderNotFound)
	require.NoError(t, ex.CancelOrder("MSFT", msft))
	require.ErrorIs(t, ex.CancelOrder("MSFT", msft), ErrOrderNotFound)

	within(t, "Stop", ex.Stop)
	out.wg.Wait()
	_, err = ex.Snapshot("AAPL", 1)
	require.ErrorIs(t, err, ErrStopped)

	require.Len(t, out.trades, 1)
	assert.Equal(t, fill{buy, sell, 100, 4, Buy}, fills(out.trades)[0])
	assert.Zero(t, ex.Dropped())

	orders := &ex.matchers["AAPL"].metrics.orders
	assert.EqualValues(t, 1, orders[Sell][Limit][New].published.Load())
	assert.EqualValues(t, 1, orders[Buy][IOC][Filled].published.Load())
	n, err := testutil.GatherAndCount(reg, "exchange_matching_latency_nanoseconds")
	require.NoError(t, err)
	assert.Equal(t, 2, n, "one histogram per symbol")
}

func TestExchangeMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	ex := NewExchange([]string{"AAPL", "MSFT"}, ExchangeConfig{Registerer: reg})
	submit := func(side Side, typ OrderType, price, qty int64) uint64 {
		id, err := ex.SubmitOrder("AAPL", side, typ, price, qty)
		require.NoError(t, err)
		return id
	}
	ex.Start(context.Background())
	out := collect(ex)
	submit(Sell, Limit, 20000, 10)
	submit(Sell, Limit, 20000, 5)
	submit(Sell, Limit, 30000, 7)
	submit(Buy, Limit, 10000, 4)
	require.NoError(t, ex.CancelOrder("AAPL", submit(Buy, Limit, 15000, 9)))
	submit(Buy, IOC, 20000, 12) // Fills the first order and part of the second.
	within(t, "Stop", ex.Stop)
	out.wg.Wait()

	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP exchange_best_price Best bid (side=buy) or ask (side=sell) price; NaN while that side is empty.
# TYPE exchange_best_price gauge
exchange_best_price{side="buy",symbol="AAPL"} 1
exchange_best_price{side="buy",symbol="MSFT"} NaN
exchange_best_price{side="sell",symbol="AAPL"} 2
exchange_best_price{side="sell",symbol="MSFT"} NaN
# HELP exchange_book_depth Number of price levels in the book.
# TYPE exchange_book_depth gauge
exchange_book_depth{side="buy",symbol="AAPL"} 1
exchange_book_depth{side="buy",symbol="MSFT"} 0
exchange_book_depth{side="sell",symbol="AAPL"} 2
exchange_book_depth{side="sell",symbol="MSFT"} 0
# HELP exchange_book_total_qty Total resting quantity in the book.
# TYPE exchange_book_total_qty gauge
exchange_book_total_qty{side="buy",symbol="AAPL"} 4
exchange_book_total_qty{side="buy",symbol="MSFT"} 0
exchange_book_total_qty{side="sell",symbol="AAPL"} 10
exchange_book_total_qty{side="sell",symbol="MSFT"} 0
# HELP exchange_inbox_length Requests waiting in the matcher's inbox.
# TYPE exchange_inbox_length gauge
exchange_inbox_length{symbol="AAPL"} 0
exchange_inbox_length{symbol="MSFT"} 0
# HELP exchange_trades_total Trades executed.
# TYPE exchange_trades_total counter
exchange_trades_total{symbol="AAPL"} 2
exchange_trades_total{symbol="MSFT"} 0
`), "exchange_best_price", "exchange_book_depth", "exchange_book_total_qty", "exchange_inbox_length", "exchange_trades_total"))
}

// A busy matcher publishes in batches. Whatever empties the inbox must publish
// the rest, even a request that is not counted itself.
func TestMetricsPublishing(t *testing.T) {
	m := newMatcher(testSymbol, 1, 0, OverflowDrop, nil, slog.Default())
	add := func(id uint64) {
		m.process(OrderRequest{Type: NewOrder, Order: newOrder(limit(id, Buy, 100, 1))})
	}
	counted := func() int64 { return m.metrics.orders[Buy][Limit][New].published.Load() }

	m.inbox <- OrderRequest{}
	for id := range uint64(publishEvery - 1) {
		add(id + 1)
	}
	assert.Zero(t, counted())
	add(publishEvery)
	assert.EqualValues(t, publishEvery, counted())
	assert.EqualValues(t, publishEvery, m.metrics.bids.totalQty.published.Load())
	add(publishEvery + 1)
	assert.EqualValues(t, publishEvery, counted())

	<-m.inbox
	m.process(OrderRequest{Type: snapshotRequest})
	assert.EqualValues(t, publishEvery+1, counted())

	m.inbox <- OrderRequest{}
	add(publishEvery + 2)
	m.finish() // As when the run is aborted with requests still queued.
	assert.EqualValues(t, publishEvery+2, counted())
}

func TestMatchingLatencyMetric(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMatcher(testSymbol, 1, reg)
	for _, ns := range []time.Duration{100, 101, 500, 100_000, 100_001} {
		m.metrics.observeLatency(ns)
	}
	m.metrics.publish(m.book)
	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP exchange_matching_latency_nanoseconds Time to process one matcher request, in nanoseconds.
# TYPE exchange_matching_latency_nanoseconds histogram
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="100"} 1
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="500"} 3
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="1000"} 3
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="5000"} 3
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="10000"} 3
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="50000"} 3
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="100000"} 4
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="+Inf"} 5
exchange_matching_latency_nanoseconds_sum{symbol="AAPL"} 200702
exchange_matching_latency_nanoseconds_count{symbol="AAPL"} 5
`), "exchange_matching_latency_nanoseconds"))
}

// Scrapes run concurrently with matching, which the race detector checks.
func TestScrapeWhileMatching(t *testing.T) {
	const orders = 5000
	reg := prometheus.NewRegistry()
	m := newMatcher(testSymbol, orders, 0, OverflowDrop, reg, slog.Default())
	for id := range uint64(orders) {
		require.NoError(t, m.Submit(OrderRequest{Type: NewOrder, Order: newOrder(limit(id+1, Buy, 100, 1))}))
	}
	m.Start(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		m.Stop()
	}()
	for running := true; running; {
		select {
		case <-stopped:
			running = false
		default:
		}
		_, err := reg.Gather()
		require.NoError(t, err)
	}
	assert.EqualValues(t, orders, m.metrics.orders[Buy][Limit][New].published.Load())
}

func TestInboxLengthMetric(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMatcher(testSymbol, 4, reg) // Not started, so requests stay queued.
	for id := range uint64(3) {
		require.NoError(t, m.Submit(OrderRequest{Type: CancelOrder, OrderID: id}))
	}
	families, err := reg.Gather()
	require.NoError(t, err)
	got := math.NaN()
	for _, f := range families {
		if f.GetName() == "exchange_inbox_length" {
			got = f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	assert.Equal(t, 3.0, got)
}

// Concurrent flow on small buffers must neither lose nor duplicate quantity.
func TestExchangeConcurrentConservation(t *testing.T) {
	symbols := []string{"AAPL", "MSFT", "GOOG"}
	ex := NewExchange(symbols, ExchangeConfig{InboxSize: 16, OutputBufSize: 4})
	ex.Start(context.Background())
	out := collect(ex)

	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			side := Side(1 + w%2)
			for i := range 500 {
				assert.NoError(t, retry(func() error {
					_, err := ex.SubmitOrder(symbols[i%3], side, Limit, int64(100+i%5), 3)
					return err
				}))
			}
		}()
	}
	wg.Wait()

	var resting int64
	for _, s := range symbols {
		var snap BookSnapshot
		require.NoError(t, retry(func() (err error) {
			snap, err = ex.Snapshot(s, 0)
			return err
		}))
		for _, l := range append(snap.Bids, snap.Asks...) {
			resting += l.Qty
		}
	}
	within(t, "Stop", ex.Stop)
	out.wg.Wait()

	var traded int64
	for _, tr := range out.trades {
		traded += tr.Qty
	}
	assert.Equal(t, int64(8*500*3), resting+2*traded)
	assert.Zero(t, ex.Dropped())
}

func TestExchangeCancelReleasesBlockedOutputs(t *testing.T) {
	ex := NewExchange([]string{testSymbol}, ExchangeConfig{InboxSize: 64, OutputBufSize: 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ex.Start(ctx)
	for range 50 { // Nobody is draining, so the matcher blocks.
		_, err := ex.SubmitOrder(testSymbol, Buy, Limit, 100, 1)
		require.NoError(t, err)
	}
	cancel()
	within(t, "Stop", ex.Stop)
	assert.ErrorIs(t, ex.CancelOrder(testSymbol, 1), ErrStopped)
}

func TestExchangeDropPolicyNeverBlocks(t *testing.T) {
	ex := NewExchange(nil, ExchangeConfig{
		Symbols: []string{testSymbol}, OutputBufSize: 1, Overflow: OverflowDrop,
	})
	ex.Start(context.Background())
	for range 50 {
		_, err := ex.SubmitOrder(testSymbol, Buy, Limit, 100, 1)
		require.NoError(t, err)
	}
	snap, err := ex.Snapshot(testSymbol, 1)
	require.NoError(t, err)
	assert.Equal(t, []L2Entry{{100, 50, 50}}, snap.Bids)
	within(t, "Stop", ex.Stop)
	assert.NotZero(t, ex.Dropped())
}

func TestExchangeStopWithoutStart(t *testing.T) {
	ex := NewExchange([]string{testSymbol}, ExchangeConfig{})
	within(t, "Stop", ex.Stop)
	_, ok := <-ex.Trades()
	assert.False(t, ok)
	ex.Start(context.Background()) // No effect after Stop.
	assert.ErrorIs(t, ex.CancelOrder(testSymbol, 1), ErrNotStarted)
}
