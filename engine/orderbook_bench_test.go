package engine

import (
	"math/rand/v2"
	"testing"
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

// BenchmarkMixedWorkload runs 60% limit, 20% market, 20% cancel.
func BenchmarkMixedWorkload(b *testing.B) {
	ob := newBenchBook()
	rng := rand.New(rand.NewPCG(1, 1))
	b.ReportAllocs()
	for i := range b.N {
		id, side := uint64(i+1), Side(1+rng.IntN(2))
		switch p := rng.IntN(10); {
		case p < 6:
			offset := rng.Int64N(20) * 100
			if side == Buy {
				offset = -offset
			}
			benchAdd(ob, id, side, Limit, benchMid+offset, 1+rng.Int64N(100))
		case p < 8:
			benchAdd(ob, id, side, Market, 0, 1+rng.Int64N(100))
		default:
			// Recent IDs, so that a realistic share are still resting.
			_ = ob.CancelOrder(id - min(id, 1+rng.Uint64N(100)))
		}
	}
}
