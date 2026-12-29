package engine

import (
	"cmp"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testSymbol = "AAPL"

// step is one action against the book: an order, or a cancel if cancel is set.
type step struct {
	id      uint64
	side    Side
	typ     OrderType
	price   int64
	qty     int64
	cancel  bool
	wantErr error
}

func limit(id uint64, side Side, price, qty int64) step {
	return step{id: id, side: side, typ: Limit, price: price, qty: qty}
}

type fill struct {
	buy, sell  uint64
	price, qty int64
	aggressor  Side
}

type final struct {
	status    OrderStatus
	remaining int64
	filled    int64
	avgPx     int64
}

func newOrder(s step) *Order {
	return &Order{ID: s.id, Symbol: testSymbol, Side: s.side, Type: s.typ, Price: s.price, Qty: s.qty}
}

func apply(ob *OrderBook, s step) error {
	if s.cancel {
		return ob.CancelOrder(s.id)
	}
	return ob.AddOrder(newOrder(s))
}

func drain[T any](ch <-chan T) []T {
	var out []T
	for {
		select {
		case v := <-ch:
			out = append(out, v)
		default:
			return out
		}
	}
}

func fills(trades []Trade) []fill {
	var out []fill
	for _, tr := range trades {
		out = append(out, fill{tr.BuyOrderID, tr.SellOrderID, tr.Price, tr.Qty, tr.AggressorSide})
	}
	return out
}

func TestOrderBook(t *testing.T) {
	tests := []struct {
		name  string
		steps []step
		fills []fill
		bids  []L2Entry
		asks  []L2Entry
		last  map[uint64]final // Last execution report per order
	}{
		{
			name:  "basic matching",
			steps: []step{limit(1, Sell, 1502500, 100), limit(2, Buy, 1502500, 100)},
			fills: []fill{{2, 1, 1502500, 100, Buy}},
			last:  map[uint64]final{1: {Filled, 0, 100, 1502500}, 2: {Filled, 0, 100, 1502500}},
		},
		{
			name:  "price improvement",
			steps: []step{limit(1, Sell, 1000000, 10), limit(2, Buy, 1010000, 10)},
			fills: []fill{{2, 1, 1000000, 10, Buy}},
			last:  map[uint64]final{2: {Filled, 0, 10, 1000000}},
		},
		{
			name:  "partial fill rests remainder",
			steps: []step{limit(1, Sell, 1000000, 40), limit(2, Buy, 1000000, 100)},
			fills: []fill{{2, 1, 1000000, 40, Buy}},
			bids:  []L2Entry{{1000000, 60, 1}},
			last:  map[uint64]final{1: {Filled, 0, 40, 1000000}, 2: {PartiallyFilled, 60, 40, 1000000}},
		},
		{
			name: "multi-level sweep",
			steps: []step{
				limit(1, Sell, 1020000, 30), limit(2, Sell, 1000000, 10), limit(3, Sell, 1010000, 20),
				{id: 4, side: Buy, typ: Market, qty: 45},
			},
			fills: []fill{{4, 2, 1000000, 10, Buy}, {4, 3, 1010000, 20, Buy}, {4, 1, 1020000, 15, Buy}},
			asks:  []L2Entry{{1020000, 15, 1}},
			// (10*100 + 20*101 + 15*102) / 45 = 101.1111
			last: map[uint64]final{1: {PartiallyFilled, 15, 15, 1020000}, 4: {Filled, 0, 45, 1011111}},
		},
		{
			name: "cancel",
			steps: []step{
				limit(1, Buy, 1000000, 10), limit(2, Buy, 1000000, 20), limit(3, Buy, 1000000, 30),
				limit(4, Buy, 990000, 5),
				{id: 2, cancel: true}, {id: 4, cancel: true},
				{id: 2, cancel: true, wantErr: ErrOrderNotFound},
			},
			bids: []L2Entry{{1000000, 40, 2}},
			last: map[uint64]final{2: {Canceled, 20, 0, 0}, 4: {Canceled, 5, 0, 0}},
		},
		{
			name:  "cancel non-existent",
			steps: []step{{id: 99, cancel: true, wantErr: ErrOrderNotFound}},
		},
		{
			name: "IOC partial",
			steps: []step{
				limit(1, Sell, 1000000, 30), limit(2, Sell, 1010000, 50),
				{id: 3, side: Buy, typ: IOC, price: 1000000, qty: 100},
			},
			fills: []fill{{3, 1, 1000000, 30, Buy}},
			asks:  []L2Entry{{1010000, 50, 1}},
			last:  map[uint64]final{3: {Canceled, 70, 30, 1000000}},
		},
		{
			name: "IOC no match",
			steps: []step{
				limit(1, Sell, 1010000, 50),
				{id: 2, side: Buy, typ: IOC, price: 1000000, qty: 10},
			},
			asks: []L2Entry{{1010000, 50, 1}},
			last: map[uint64]final{2: {Canceled, 10, 0, 0}},
		},
		{
			name: "FOK success",
			steps: []step{
				limit(1, Sell, 1000000, 50), limit(2, Sell, 1010000, 50),
				{id: 3, side: Buy, typ: FOK, price: 1010000, qty: 100},
			},
			fills: []fill{{3, 1, 1000000, 50, Buy}, {3, 2, 1010000, 50, Buy}},
			last:  map[uint64]final{3: {Filled, 0, 100, 1005000}},
		},
		{
			name: "FOK reject leaves book unchanged",
			steps: []step{
				// Enough quantity in total, but not at acceptable prices.
				limit(1, Sell, 1000000, 50), limit(2, Sell, 1010000, 50),
				{id: 3, side: Buy, typ: FOK, price: 1000000, qty: 51, wantErr: ErrInsufficientLiquidity},
			},
			asks: []L2Entry{{1000000, 50, 1}, {1010000, 50, 1}},
			last: map[uint64]final{1: {New, 50, 0, 0}, 3: {Rejected, 51, 0, 0}},
		},
		{
			name: "price-time priority",
			steps: []step{
				limit(1, Buy, 1000000, 10), limit(2, Buy, 1000000, 10), limit(3, Buy, 1010000, 10),
				limit(4, Sell, 1000000, 25),
			},
			fills: []fill{{3, 4, 1010000, 10, Sell}, {1, 4, 1000000, 10, Sell}, {2, 4, 1000000, 5, Sell}},
			bids:  []L2Entry{{1000000, 5, 1}},
		},
		{
			name: "market order on empty book",
			steps: []step{
				limit(1, Buy, 1000000, 10), // Own side does not count as liquidity.
				{id: 2, side: Buy, typ: Market, qty: 10, wantErr: ErrNoLiquidity},
			},
			bids: []L2Entry{{1000000, 10, 1}},
			last: map[uint64]final{2: {Rejected, 10, 0, 0}},
		},
		{
			name: "market order cancels unfilled remainder",
			steps: []step{
				limit(1, Buy, 1000000, 10),
				{id: 2, side: Sell, typ: Market, qty: 25},
			},
			fills: []fill{{1, 2, 1000000, 10, Sell}},
			last:  map[uint64]final{2: {Canceled, 15, 10, 1000000}},
		},
		{
			name: "invalid orders are rejected",
			steps: []step{
				limit(1, Buy, 1000000, 10),
				{id: 1, side: Buy, typ: Limit, price: 1000000, qty: 5, wantErr: ErrDuplicateOrder},
				{id: 2, side: Buy, typ: Limit, price: 0, qty: 5, wantErr: ErrInvalidOrder},
				{id: 3, side: Buy, typ: Limit, price: 1000000, qty: 0, wantErr: ErrInvalidOrder},
				{id: 4, side: Buy, typ: Limit, price: 1000000, qty: MaxOrderQty + 1, wantErr: ErrInvalidOrder},
				{id: 5, side: 0, typ: Limit, price: 1000000, qty: 5, wantErr: ErrInvalidOrder},
				{id: 6, side: Buy, typ: 9, price: 1000000, qty: 5, wantErr: ErrInvalidOrder},
			},
			bids: []L2Entry{{1000000, 10, 1}},
			last: map[uint64]final{2: {Rejected, 5, 0, 0}, 6: {Rejected, 5, 0, 0}},
		},
		{
			name: "average price does not overflow 64 bits",
			steps: []step{
				limit(1, Sell, math.MaxInt64-1, MaxOrderQty), limit(2, Sell, math.MaxInt64, MaxOrderQty),
				limit(3, Buy, 1, 1),
				{id: 4, side: Buy, typ: Market, qty: MaxOrderQty},
			},
			fills: []fill{{4, 1, math.MaxInt64 - 1, MaxOrderQty, Buy}},
			bids:  []L2Entry{{1, 1, 1}},
			asks:  []L2Entry{{math.MaxInt64, MaxOrderQty, 1}},
			last:  map[uint64]final{4: {Filled, 0, MaxOrderQty, math.MaxInt64 - 1}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ob := NewOrderBook(testSymbol, 64)
			for i, s := range tt.steps {
				require.ErrorIs(t, apply(ob, s), s.wantErr, "step %d", i)
			}

			assert.Equal(t, tt.fills, fills(drain(ob.Trades)))
			snap := ob.Snapshot(0)
			assert.ElementsMatch(t, tt.bids, snap.Bids)
			assert.ElementsMatch(t, tt.asks, snap.Asks)

			got := map[uint64]final{}
			for _, r := range drain(ob.ExecRpts) {
				got[r.OrderID] = final{r.Status, r.Qty, r.FilledQty, r.AvgFillPx}
			}
			for id, want := range tt.last {
				assert.Equal(t, want, got[id], "order %d", id)
			}
		})
	}
}

func TestOrderBookEventSequence(t *testing.T) {
	ob := NewOrderBook(testSymbol, 64)
	for _, s := range []step{
		limit(1, Sell, 1000000, 10), limit(2, Sell, 1000000, 10), limit(3, Buy, 1000000, 15),
	} {
		require.NoError(t, apply(ob, s))
	}

	type event struct {
		id     uint64
		status OrderStatus
		trade  uint64
	}
	var got []event
	for _, r := range drain(ob.ExecRpts) {
		got = append(got, event{r.OrderID, r.Status, r.TradeID})
	}
	assert.Equal(t, []event{
		{1, New, 0}, {2, New, 0},
		{3, New, 0},
		{3, PartiallyFilled, 1}, {1, Filled, 1},
		{3, Filled, 2}, {2, PartiallyFilled, 2},
	}, got)

	var qtys []int64
	for _, u := range drain(ob.L2Updates) {
		assert.Equal(t, Sell, u.Side)
		qtys = append(qtys, u.Qty)
	}
	assert.Equal(t, []int64{10, 20, 10, 5}, qtys)
}

func TestOrderBookSnapshotAndBest(t *testing.T) {
	ob := NewOrderBook(testSymbol, 64)
	price, qty := ob.BestBid()
	assert.Zero(t, price)
	assert.Zero(t, qty)

	for i, s := range []step{
		limit(1, Buy, 99, 1), limit(2, Buy, 98, 2), limit(3, Buy, 97, 3),
		limit(4, Sell, 101, 4), limit(5, Sell, 102, 5), limit(6, Sell, 103, 6),
	} {
		require.NoError(t, apply(ob, s), "step %d", i)
	}
	snap := ob.Snapshot(2)
	assert.Equal(t, []L2Entry{{99, 1, 1}, {98, 2, 1}}, snap.Bids)
	assert.Equal(t, []L2Entry{{101, 4, 1}, {102, 5, 1}}, snap.Asks)
	assert.Len(t, ob.Snapshot(0).Bids, 3)

	price, qty = ob.BestBid()
	assert.Equal(t, [2]int64{99, 1}, [2]int64{price, qty})
	price, qty = ob.BestAsk()
	assert.Equal(t, [2]int64{101, 4}, [2]int64{price, qty})
}

func TestPriceHelpers(t *testing.T) {
	assert.Equal(t, int64(1502500), PriceFromFloat(150.25))
	assert.Equal(t, int64(11000), PriceFromFloat(1.1)) // 1.1*10000 is not exact
	assert.InDelta(t, 150.25, PriceToFloat(1502500), 0)
	assert.Equal(t, "150.2500", FormatPrice(1502500))
}

// refBook is a deliberately naive book: a flat slice in arrival order, searched
// linearly. It serves as the oracle for the randomized test.
type refBook struct{ resting []step }

func (r *refBook) best(taker step) int {
	best := -1
	for i, o := range r.resting {
		if o.side == taker.side {
			continue
		}
		ok := taker.typ == Market || o.price == taker.price || (o.price < taker.price) == (taker.side == Buy)
		if !ok {
			continue
		}
		if best < 0 || (o.price != r.resting[best].price && (o.price < r.resting[best].price) == (taker.side == Buy)) {
			best = i
		}
	}
	return best
}

func (r *refBook) add(s step) []fill {
	saved := slices.Clone(r.resting)
	var out []fill
	for s.qty > 0 {
		i := r.best(s)
		if i < 0 {
			break
		}
		maker := &r.resting[i]
		q := min(s.qty, maker.qty)
		f := fill{s.id, maker.id, maker.price, q, s.side}
		if s.side == Sell {
			f.buy, f.sell = maker.id, s.id
		}
		out = append(out, f)
		s.qty -= q
		maker.qty -= q
		if maker.qty == 0 {
			r.resting = slices.Delete(r.resting, i, i+1)
		}
	}
	if s.typ == FOK && s.qty > 0 {
		r.resting = saved
		return nil
	}
	if s.typ == Limit && s.qty > 0 {
		r.resting = append(r.resting, s)
	}
	return out
}

func (r *refBook) cancel(id uint64) bool {
	i := slices.IndexFunc(r.resting, func(o step) bool { return o.id == id })
	if i < 0 {
		return false
	}
	r.resting = slices.Delete(r.resting, i, i+1)
	return true
}

func (r *refBook) levels(side Side) []L2Entry {
	byPrice := map[int64]L2Entry{}
	for _, o := range r.resting {
		if o.side == side {
			e := byPrice[o.price]
			byPrice[o.price] = L2Entry{o.price, e.Qty + o.qty, e.Count + 1}
		}
	}
	out := []L2Entry{}
	for _, e := range byPrice {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b L2Entry) int {
		if side == Buy {
			a, b = b, a
		}
		return cmp.Compare(a.Price, b.Price)
	})
	return out
}

// TestOrderBookMatchesReference checks random order flow against refBook, and
// that replaying the L2 updates reconstructs the same book.
func TestOrderBookMatchesReference(t *testing.T) {
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 0))
		ob, ref := NewOrderBook(testSymbol, 1024), &refBook{}
		replay := map[Side]map[int64]int64{Buy: {}, Sell: {}}

		for id := uint64(1); id <= 1000; id++ {
			if rng.IntN(4) == 0 {
				target := 1 + rng.Uint64N(id)
				assert.Equal(t, ref.cancel(target), ob.CancelOrder(target) == nil)
			} else {
				s := step{
					id: id, side: Side(1 + rng.IntN(2)), typ: OrderType(1 + rng.IntN(4)),
					price: 100 + rng.Int64N(12), qty: 1 + rng.Int64N(50),
				}
				if rng.IntN(2) == 0 {
					s.typ = Limit
				}
				_ = ob.AddOrder(newOrder(s)) // Rejections show up as missing fills.
				require.Equal(t, ref.add(s), fills(drain(ob.Trades)), "seed %d order %d", seed, id)
			}

			snap := ob.Snapshot(0)
			require.Equal(t, ref.levels(Buy), snap.Bids, "seed %d order %d", seed, id)
			require.Equal(t, ref.levels(Sell), snap.Asks, "seed %d order %d", seed, id)
			require.Len(t, ob.orders, len(ref.resting))

			for _, u := range drain(ob.L2Updates) {
				if u.Qty == 0 {
					delete(replay[u.Side], u.Price)
				} else {
					replay[u.Side][u.Price] = u.Qty
				}
			}
			for side, levels := range map[Side][]L2Entry{Buy: snap.Bids, Sell: snap.Asks} {
				require.Len(t, replay[side], len(levels))
				var total int64
				for _, l := range levels {
					require.Equal(t, l.Qty, replay[side][l.Price])
					total += l.Qty
				}
				require.Equal(t, total, *ob.restingQty(side))
			}
			drain(ob.ExecRpts)
		}
	}
}
