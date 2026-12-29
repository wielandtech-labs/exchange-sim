package feed

import (
	"encoding/json"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wielandtech-labs/exchange-sim/engine"
)

type fakeSub struct{ msgs chan []byte }

func newFakeSub(buffer int) *fakeSub { return &fakeSub{msgs: make(chan []byte, buffer)} }

func (s *fakeSub) Send(msg []byte) bool {
	select {
	case s.msgs <- msg:
		return true
	default:
		return false
	}
}

func (s *fakeSub) next(t *testing.T) map[string]any {
	t.Helper()
	select {
	case msg := <-s.msgs:
		var m map[string]any
		require.NoError(t, json.Unmarshal(msg, &m))
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("no message")
		return nil
	}
}

type harness struct {
	hub    *Hub
	trades chan engine.Trade
	l2     chan engine.L2Update
	closed bool
}

// start runs a hub on unbuffered inputs: once a send returns, everything sent
// before it has been fully published.
func start(t *testing.T, symbols ...string) *harness {
	h := &harness{hub: NewHub(symbols, nil), trades: make(chan engine.Trade), l2: make(chan engine.L2Update)}
	go h.hub.Run(h.trades, h.l2)
	t.Cleanup(h.stop)
	return h
}

func (h *harness) stop() {
	if !h.closed {
		h.closed = true
		close(h.trades)
		close(h.l2)
		<-h.hub.done
	}
}

func update(symbol string, side engine.Side, price, qty int64, count int32) engine.L2Update {
	return engine.L2Update{Symbol: symbol, Side: side, Price: price, Qty: qty, Count: count, Timestamp: 1e18}
}

func TestBookSubscription(t *testing.T) {
	h := start(t, "BRK.B", "MSFT")
	h.l2 <- update("BRK.B", engine.Buy, 10000, 5, 1)
	h.l2 <- update("BRK.B", engine.Buy, 20000, 6, 2)
	h.l2 <- update("BRK.B", engine.Sell, 40000, 7, 3)
	h.l2 <- update("BRK.B", engine.Sell, 30000, 8, 4)
	h.l2 <- update("BRK.B", engine.Buy, 15000, 9, 1)
	h.l2 <- update("BRK.B", engine.Buy, 15000, 0, 0)

	sub := newFakeSub(10)
	require.NoError(t, h.hub.Subscribe(sub, []string{"book.BRK.B"}))
	require.NoError(t, h.hub.Subscribe(sub, []string{"book.BRK.B"}), "resubscribing is a no-op")
	h.l2 <- update("MSFT", engine.Buy, 10000, 1, 1)
	h.l2 <- update("BRK.B", engine.Sell, 30000, 0, 0)

	level := func(price string, qty, count float64) map[string]any {
		return map[string]any{"price": price, "qty": qty, "count": count}
	}
	assert.Equal(t, map[string]any{
		"type": "book_snapshot", "symbol": "BRK.B", "timestamp": "2001-09-09T01:46:40.000000Z",
		"bids": []any{level("2.0000", 6, 2), level("1.0000", 5, 1)},
		"asks": []any{level("3.0000", 8, 4), level("4.0000", 7, 3)},
	}, sub.next(t))
	assert.Equal(t, map[string]any{
		"type": "book_update", "symbol": "BRK.B", "side": "ask", "price": "3.0000", "qty": 0.0,
		"timestamp": "2001-09-09T01:46:40.000000Z",
	}, sub.next(t))
	h.stop()
	assert.Empty(t, sub.msgs)
}

func TestEmptyBookSnapshotHasArrays(t *testing.T) {
	h := start(t, "AAPL")
	sub := newFakeSub(1)
	require.NoError(t, h.hub.Subscribe(sub, []string{"book.AAPL"}))
	m := sub.next(t)
	assert.Equal(t, []any{}, m["bids"])
	assert.Equal(t, []any{}, m["asks"])
}

func TestTradeSubscriptionLifecycle(t *testing.T) {
	h := start(t, "AAPL", "MSFT")
	a, b := newFakeSub(10), newFakeSub(10)
	require.ErrorIs(t, h.hub.Subscribe(a, []string{"trades.AAPL", "trades.TSLA"}), ErrUnknownChannel)
	require.ErrorIs(t, h.hub.Subscribe(a, []string{"quotes.AAPL"}), ErrUnknownChannel)
	require.ErrorIs(t, h.hub.Subscribe(a, []string{"AAPL"}), ErrUnknownChannel)
	trade := engine.Trade{Symbol: "AAPL", Price: 1502500, Qty: 50, AggressorSide: engine.Buy, Timestamp: 1e18}
	h.trades <- trade // Nobody is subscribed: a failed Subscribe must not be partial.

	require.NoError(t, h.hub.Subscribe(a, []string{"trades.AAPL", "trades.MSFT"}))
	require.NoError(t, h.hub.Subscribe(b, []string{"trades.AAPL"}))
	h.trades <- trade
	want := map[string]any{"type": "trade", "symbol": "AAPL", "price": "150.2500", "qty": 50.0,
		"aggressor": "buy", "timestamp": "2001-09-09T01:46:40.000000Z"}
	assert.Equal(t, want, a.next(t))
	assert.Equal(t, want, b.next(t))

	require.NoError(t, h.hub.Unsubscribe(a, []string{"trades.AAPL"}))
	h.hub.Remove(b)
	h.trades <- trade
	trade.Symbol = "MSFT"
	h.trades <- trade
	assert.Equal(t, "MSFT", a.next(t)["symbol"])

	h.stop()
	assert.Empty(t, a.msgs)
	assert.Empty(t, b.msgs)
	assert.ErrorIs(t, h.hub.Subscribe(a, []string{"trades.AAPL"}), ErrClosed)
	h.hub.Remove(a) // Must not hang.
}

func TestSlowSubscriberIsDropped(t *testing.T) {
	h := start(t, "AAPL", "MSFT")
	slow, fast := newFakeSub(1), newFakeSub(10)
	channels := []string{"trades.AAPL", "trades.MSFT"}
	require.NoError(t, h.hub.Subscribe(slow, channels))
	require.NoError(t, h.hub.Subscribe(fast, channels))
	h.trades <- engine.Trade{Symbol: "AAPL"}
	h.trades <- engine.Trade{Symbol: "AAPL"} // Overflows slow.
	h.trades <- engine.Trade{Symbol: "AAPL"} // Accepted only once the overflow was handled.
	assert.Equal(t, "AAPL", slow.next(t)["symbol"])
	h.trades <- engine.Trade{Symbol: "MSFT"}
	h.stop()
	assert.Empty(t, slow.msgs, "must be dropped from every channel")
	assert.Len(t, fast.msgs, 4)
}

func TestRecentTrades(t *testing.T) {
	h := start(t, "AAPL")
	recent, ok := h.hub.RecentTrades("AAPL")
	require.True(t, ok)
	assert.Empty(t, recent)
	for id := uint64(1); id <= RecentTradeCount+5; id++ {
		h.trades <- engine.Trade{ID: id, Symbol: "AAPL"}
	}
	h.stop()
	recent, _ = h.hub.RecentTrades("AAPL")
	require.Len(t, recent, RecentTradeCount)
	assert.EqualValues(t, RecentTradeCount+5, recent[0].ID)
	assert.EqualValues(t, 6, recent[RecentTradeCount-1].ID)
	_, ok = h.hub.RecentTrades("TSLA")
	assert.False(t, ok)
}

// A client that applies a snapshot and the updates after it must end up with
// the engine's own book, however its subscription is timed.
func TestReplicaMatchesEngine(t *testing.T) {
	book := engine.NewOrderBook("AAPL", 1<<16)
	h := start(t, "AAPL")
	sub := newFakeSub(1 << 16)
	rng := rand.New(rand.NewSource(1))
	const orders = 3000
	for id := uint64(1); id <= orders; id++ {
		if id == orders/2 {
			require.NoError(t, h.hub.Subscribe(sub, []string{"book.AAPL"}))
		}
		if rng.Intn(4) == 0 {
			_ = book.CancelOrder(uint64(rng.Int63n(int64(id)))) // May already be gone.
		} else {
			o := book.AcquireOrder()
			o.ID, o.Symbol, o.Side, o.Type = id, "AAPL", engine.Side(1+rng.Intn(2)), engine.Limit
			o.Price, o.Qty = 1000+rng.Int63n(30), 1+rng.Int63n(50)
			require.NoError(t, book.AddOrder(o))
		}
		for len(book.L2Updates) > 0 {
			h.l2 <- <-book.L2Updates
		}
		for len(book.Trades) > 0 {
			<-book.Trades
		}
		for len(book.ExecRpts) > 0 {
			<-book.ExecRpts
		}
	}
	h.stop()

	want := book.Snapshot(0)
	got := h.hub.symbols["AAPL"].book.snapshot("AAPL")
	assert.Equal(t, want.Bids, got.Bids)
	assert.Equal(t, want.Asks, got.Asks)

	client := map[string]map[string]float64{"bid": {}, "ask": {}}
	first := sub.next(t)
	require.Equal(t, "book_snapshot", first["type"])
	for side, key := range map[string]string{"bid": "bids", "ask": "asks"} {
		for _, l := range first[key].([]any) {
			l := l.(map[string]any)
			client[side][l["price"].(string)] = l["qty"].(float64)
		}
	}
	for len(sub.msgs) > 0 {
		m := sub.next(t)
		side, price := client[m["side"].(string)], m["price"].(string)
		if side[price] = m["qty"].(float64); side[price] == 0 {
			delete(side, price)
		}
	}
	for side, entries := range map[string][]engine.L2Entry{"bid": want.Bids, "ask": want.Asks} {
		levels := map[string]float64{}
		for _, e := range entries {
			levels[engine.FormatPrice(e.Price)] = float64(e.Qty)
		}
		assert.Equal(t, levels, client[side])
	}
}
