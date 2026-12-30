package engine

import (
	"log/slog"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const benchMid = 1_000_000

// newBenchBook returns a book that discards its output, so that benchmarks
// measure matching rather than a consumer.
func newBenchBook() *OrderBook {
	ob := NewOrderBook(testSymbol, 0)
	ob.out.policy = OverflowDrop
	return ob
}

func benchAdd(ob *OrderBook, id uint64, side Side, typ OrderType, price, qty int64) {
	o := ob.AcquireOrder()
	o.ID, o.Symbol, o.Side, o.Type, o.Price, o.Qty = id, testSymbol, side, typ, price, qty
	_ = ob.AddOrder(o)
}

// BenchmarkAddLimitOrder adds non-crossing orders across 100 price levels.
func BenchmarkAddLimitOrder(b *testing.B) {
	ob := newBenchBook()
	b.ReportAllocs()
	for i := range b.N {
		benchAdd(ob, uint64(i+1), Buy, Limit, benchMid-int64(i%100)*100, 10)
	}
}

// BenchmarkMatchLimitOrder fully fills one resting order per iteration.
func BenchmarkMatchLimitOrder(b *testing.B) {
	ob := newBenchBook()
	for i := range b.N {
		benchAdd(ob, uint64(i+1), Sell, Limit, benchMid+int64(i%100)*100, 10)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		benchAdd(ob, uint64(b.N+i+1), Buy, Limit, benchMid+10_000, 10)
	}
}

// BenchmarkCancelOrder cancels resting orders in random order.
func BenchmarkCancelOrder(b *testing.B) {
	ob := newBenchBook()
	for i := range b.N {
		benchAdd(ob, uint64(i+1), Buy, Limit, benchMid-int64(i%100)*100, 10)
	}
	ids := rand.New(rand.NewPCG(1, 1)).Perm(b.N)
	b.ReportAllocs()
	b.ResetTimer()
	for _, id := range ids {
		if err := ob.CancelOrder(uint64(id + 1)); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkSnapshot(b *testing.B, depth int) {
	ob := newBenchBook()
	for i := range 200 {
		offset := int64(i%100+1) * 100
		benchAdd(ob, uint64(2*i+1), Buy, Limit, benchMid-offset, 10)
		benchAdd(ob, uint64(2*i+2), Sell, Limit, benchMid+offset, 10)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		ob.Snapshot(depth)
	}
}

func BenchmarkSnapshot10(b *testing.B) { benchmarkSnapshot(b, 10) }

func BenchmarkSnapshot50(b *testing.B) { benchmarkSnapshot(b, 50) }

// mixedWorkload returns a function that sends one request to ob: 60% limit, 20%
// market, 20% cancel. IDs must count up from 1.
func mixedWorkload(ob *OrderBook) func(id uint64) {
	return mixedRequests(ob, func(req OrderRequest) {
		if req.Type == CancelOrder {
			_ = ob.CancelOrder(req.OrderID)
		} else {
			_ = ob.AddOrder(req.Order)
		}
	})
}

// mixedRequests is mixedWorkload with the requests going to send, which must
// pass them on to ob.
func mixedRequests(ob *OrderBook, send func(OrderRequest)) func(id uint64) {
	rng := rand.New(rand.NewPCG(1, 1))
	add := func(id uint64, side Side, typ OrderType, price, qty int64) {
		o := ob.AcquireOrder()
		o.ID, o.Symbol, o.Side, o.Type, o.Price, o.Qty = id, testSymbol, side, typ, price, qty
		send(OrderRequest{Type: NewOrder, Order: o})
	}
	return func(id uint64) {
		side := Side(1 + rng.IntN(2))
		switch p := rng.IntN(10); {
		case p < 6:
			offset := rng.Int64N(20) * 100
			if side == Buy {
				offset = -offset
			}
			add(id, side, Limit, benchMid+offset, 1+rng.Int64N(100))
		case p < 8:
			add(id, side, Market, 0, 1+rng.Int64N(100))
		default:
			// Recent IDs, so that a realistic share are still resting.
			send(OrderRequest{Type: CancelOrder, OrderID: id - min(id, 1+rng.Uint64N(100))})
		}
	}
}

// BenchmarkMixedWorkload runs 60% limit, 20% market, 20% cancel.
func BenchmarkMixedWorkload(b *testing.B) {
	request := mixedWorkload(newBenchBook())
	b.ReportAllocs()
	for i := range b.N {
		request(uint64(i + 1))
	}
}

// BenchmarkMixedWorkloadP99 times each request of the mixed workload and reports
// the 99th percentile, which CI compares with the base commit's. Its ns/op
// includes the cost of reading the clock.
func BenchmarkMixedWorkloadP99(b *testing.B) {
	request := mixedWorkload(newBenchBook())
	latencies := make([]time.Duration, b.N)
	b.ResetTimer()
	for i := range b.N {
		start := time.Now()
		request(uint64(i + 1))
		latencies[i] = time.Since(start)
	}
	b.StopTimer()
	slices.Sort(latencies)
	b.ReportMetric(float64(latencies[b.N*99/100]), "p99-ns")
}

// BenchmarkOrderPool compares taking orders from the book's pool with allocating
// each one. Every pair of orders trades, so both become garbage or go back.
func BenchmarkOrderPool(b *testing.B) {
	run := func(b *testing.B, acquire func(*OrderBook) *Order) {
		ob := newBenchBook()
		add := func(id uint64, side Side) {
			o := acquire(ob)
			o.ID, o.Symbol, o.Side, o.Type, o.Price, o.Qty = id, testSymbol, side, Limit, benchMid, 10
			_ = ob.AddOrder(o)
		}
		add(1, Sell) // Keeps the price level, and so its allocation, out of the comparison.
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			add(uint64(2*i+2), Sell)
			add(uint64(2*i+3), Buy)
		}
	}
	b.Run("pooled", func(b *testing.B) { run(b, (*OrderBook).AcquireOrder) })
	b.Run("allocated", func(b *testing.B) {
		// The book still offers finished orders to the pool, but nothing takes them.
		run(b, func(*OrderBook) *Order { return new(Order) })
	})
}

// BenchmarkRestingOrderMemory reports the heap that a book of 1M orders holds.
func BenchmarkRestingOrderMemory(b *testing.B) {
	const orders = 1_000_000
	heap := func() uint64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	for range b.N {
		before := heap()
		ob := newBenchBook()
		for i := range orders {
			benchAdd(ob, uint64(i+1), Buy, Limit, benchMid-int64(i%1000)*100, 10)
		}
		b.ReportMetric(float64(heap()-before)/(1<<20), "MB/1M-orders")
		runtime.KeepAlive(ob)
	}
}

// BenchmarkMetricsOverhead runs the mixed workload directly on a book and through
// Matcher.process, which adds the metrics. It publishes them after every request
// if the inbox is empty (idle), but only now and then if more are waiting (busy).
func BenchmarkMetricsOverhead(b *testing.B) {
	b.Run("book", func(b *testing.B) {
		request := mixedWorkload(newBenchBook())
		for i := range b.N {
			request(uint64(i + 1))
		}
	})
	matcher := func(b *testing.B, queued int) {
		m := newMatcher(testSymbol, 1, 0, OverflowDrop, prometheus.NewRegistry(), slog.Default())
		for range queued {
			m.inbox <- OrderRequest{} // Never received.
		}
		request := mixedRequests(m.book, m.process)
		for i := range b.N {
			request(uint64(i + 1))
		}
	}
	b.Run("busy", func(b *testing.B) { matcher(b, 1) })
	b.Run("idle", func(b *testing.B) { matcher(b, 0) })
}
