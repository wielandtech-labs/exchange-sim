package engine

import (
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/tidwall/btree"
)

// OrderBook is a limit order book for one symbol with price-time priority
// matching.
//
// It is NOT safe for concurrent use: it is owned by a single Matcher goroutine,
// which is what lets the matching path run without locks. Only the output
// channels and AcquireOrder may be used from other goroutines.
type OrderBook struct {
	symbol string
	bids   *btree.BTreeG[*PriceLevel] // Sorted descending (best bid first)
	asks   *btree.BTreeG[*PriceLevel] // Sorted ascending (best ask first)
	orders map[uint64]*Order          // All live orders by ID

	bidQty, askQty int64 // Total resting quantity per side

	tradeSeq  uint64 // Monotonic trade ID counter
	orderPool sync.Pool
	probe     PriceLevel // Reusable tree lookup key, avoids an allocation per lookup
	out       emitter

	// Output channels (buffered). By default a full channel blocks the book, so
	// all three must be drained.
	Trades    chan Trade
	ExecRpts  chan ExecutionReport
	L2Updates chan L2Update
}

// NewOrderBook creates an empty book whose output channels each buffer
// outputBufSize events.
func NewOrderBook(symbol string, outputBufSize int) *OrderBook {
	// The trees' built-in locking is redundant under single-goroutine ownership.
	opts := btree.Options{NoLocks: true}
	return &OrderBook{
		symbol:    symbol,
		bids:      btree.NewBTreeGOptions(func(a, b *PriceLevel) bool { return a.Price > b.Price }, opts),
		asks:      btree.NewBTreeGOptions(func(a, b *PriceLevel) bool { return a.Price < b.Price }, opts),
		orders:    make(map[uint64]*Order),
		orderPool: sync.Pool{New: func() any { return new(Order) }},
		Trades:    make(chan Trade, outputBufSize),
		ExecRpts:  make(chan ExecutionReport, outputBufSize),
		L2Updates: make(chan L2Update, outputBufSize),
	}
}

// AcquireOrder returns a zeroed Order from the book's pool. It is safe for
// concurrent use.
func (ob *OrderBook) AcquireOrder() *Order {
	return ob.orderPool.Get().(*Order)
}

func (ob *OrderBook) releaseOrder(o *Order) {
	*o = Order{}
	ob.orderPool.Put(o)
}

// AddOrder processes a new order and emits the resulting trades, execution
// reports and L2 updates.
//
//   - Limit: matches what it can and rests any remainder.
//   - Market: matches available liquidity and cancels any remainder. Rejected
//     with ErrNoLiquidity if the opposite side is empty.
//   - IOC: like Limit, but cancels any remainder instead of resting it.
//   - FOK: fills in full or is rejected with ErrInsufficientLiquidity, leaving
//     the book unchanged.
//
// The book takes ownership of o, whether or not an error is returned, and
// recycles it once terminal. Callers must not touch o afterwards.
func (ob *OrderBook) AddOrder(o *Order) error {
	_, err := ob.add(o, time.Now().UnixNano())
	return err
}

// add implements AddOrder at time now, in Unix nanoseconds. It also returns the
// order's status after processing, which the caller can no longer read from the
// recycled order.
func (ob *OrderBook) add(o *Order, now int64) (OrderStatus, error) {
	if o.Timestamp == 0 {
		o.Timestamp = now
	}
	o.OrigQty = o.Qty
	if o.Type == Market {
		o.Price = 0
	}

	if err := ob.accept(o); err != nil {
		o.Status = Rejected
		ob.report(o, 0, now)
		ob.releaseOrder(o)
		return Rejected, err
	}

	o.Status = New
	ob.report(o, 0, now)
	ob.match(o, now)

	switch {
	case o.Qty == 0: // Filled; already reported by the last fill.
	case o.Type == Limit:
		ob.rest(o, now)
		return o.Status, nil // Still live, so not recycled.
	default:
		o.Status = Canceled
		ob.report(o, 0, now)
	}
	status := o.Status
	ob.releaseOrder(o)
	return status, nil
}

// accept decides whether an order may enter matching. It does not modify the book.
func (ob *OrderBook) accept(o *Order) error {
	if o.Symbol != ob.symbol {
		return fmt.Errorf("%w: symbol %q sent to %q book", ErrInvalidOrder, o.Symbol, ob.symbol)
	}
	if err := validateOrder(o.Side, o.Type, o.Price, o.Qty); err != nil {
		return err
	}
	if _, live := ob.orders[o.ID]; live {
		return ErrDuplicateOrder
	}
	switch o.Type {
	case Market:
		if ob.opposite(o.Side).Len() == 0 {
			return ErrNoLiquidity
		}
	case FOK:
		if !ob.canFill(o) {
			return ErrInsufficientLiquidity
		}
	}
	return nil
}

// CancelOrder removes an order from the book.
// Returns ErrOrderNotFound if the order doesn't exist or is already terminal.
func (ob *OrderBook) CancelOrder(orderID uint64) error {
	return ob.cancel(orderID, time.Now().UnixNano())
}

// cancel implements CancelOrder at time now, in Unix nanoseconds.
func (ob *OrderBook) cancel(orderID uint64, now int64) error {
	o, ok := ob.orders[orderID]
	if !ok {
		return ErrOrderNotFound
	}
	level := o.level
	ob.removeResting(o)

	o.Status = Canceled
	ob.report(o, 0, now)
	ob.l2(o.Side, level, now)
	ob.releaseOrder(o)
	return nil
}

// Snapshot returns the current L2 book state (top depth levels per side).
// A depth of zero or less returns every level.
func (ob *OrderBook) Snapshot(depth int) BookSnapshot {
	return BookSnapshot{
		Symbol:    ob.symbol,
		Bids:      topLevels(ob.bids, depth),
		Asks:      topLevels(ob.asks, depth),
		Timestamp: time.Now().UnixNano(),
	}
}

func topLevels(tree *btree.BTreeG[*PriceLevel], depth int) []L2Entry {
	if depth <= 0 || depth > tree.Len() {
		depth = tree.Len()
	}
	entries := make([]L2Entry, 0, depth)
	if depth == 0 {
		return entries
	}
	tree.Scan(func(l *PriceLevel) bool {
		entries = append(entries, L2Entry{Price: l.Price, Qty: l.TotalQty, Count: l.Count})
		return len(entries) < depth
	})
	return entries
}

// BestBid returns the best bid price and quantity, or (0, 0) if empty.
func (ob *OrderBook) BestBid() (price, qty int64) { return best(ob.bids) }

// BestAsk returns the best ask price and quantity, or (0, 0) if empty.
func (ob *OrderBook) BestAsk() (price, qty int64) { return best(ob.asks) }

func best(tree *btree.BTreeG[*PriceLevel]) (price, qty int64) {
	l, ok := tree.Min()
	if !ok {
		return 0, 0
	}
	return l.Price, l.TotalQty
}

func (ob *OrderBook) own(s Side) *btree.BTreeG[*PriceLevel] {
	if s == Buy {
		return ob.bids
	}
	return ob.asks
}

func (ob *OrderBook) opposite(s Side) *btree.BTreeG[*PriceLevel] {
	if s == Buy {
		return ob.asks
	}
	return ob.bids
}

func (ob *OrderBook) restingQty(s Side) *int64 {
	if s == Buy {
		return &ob.bidQty
	}
	return &ob.askQty
}

// limitPrice is the worst price an order will trade at.
func limitPrice(o *Order) int64 {
	if o.Type != Market {
		return o.Price
	}
	if o.Side == Buy {
		return math.MaxInt64
	}
	return 0
}

func crosses(side Side, limit, levelPrice int64) bool {
	if side == Buy {
		return levelPrice <= limit
	}
	return levelPrice >= limit
}

// canFill reports whether the opposite side can fill o completely.
func (ob *OrderBook) canFill(o *Order) bool {
	need, limit := o.Qty, limitPrice(o)
	ob.opposite(o.Side).Scan(func(l *PriceLevel) bool {
		if !crosses(o.Side, limit, l.Price) {
			return false
		}
		need -= l.TotalQty
		return need > 0
	})
	return need <= 0
}

// match fills o against the opposite side, best price first and FIFO within a
// price, until it is filled or no acceptable level remains.
func (ob *OrderBook) match(o *Order, now int64) {
	levels, limit := ob.opposite(o.Side), limitPrice(o)
	for o.Qty > 0 {
		level, ok := levels.Min()
		if !ok || !crosses(o.Side, limit, level.Price) {
			return
		}
		for o.Qty > 0 && level.Count > 0 {
			ob.fill(o, level.head, now)
		}
	}
}

// fill executes one trade between the aggressor and a resting order, at the
// resting order's price.
func (ob *OrderBook) fill(taker, maker *Order, now int64) {
	level := maker.level
	price, qty := level.Price, min(taker.Qty, maker.Qty)

	taker.applyFill(price, qty)
	maker.applyFill(price, qty)
	level.TotalQty -= qty
	*ob.restingQty(maker.Side) -= qty
	if maker.Qty == 0 {
		ob.removeResting(maker)
	}

	ob.tradeSeq++
	trade := Trade{
		ID:            ob.tradeSeq,
		Symbol:        ob.symbol,
		Price:         price,
		Qty:           qty,
		BuyOrderID:    taker.ID,
		SellOrderID:   maker.ID,
		AggressorSide: taker.Side,
		Timestamp:     now,
	}
	if taker.Side == Sell {
		trade.BuyOrderID, trade.SellOrderID = maker.ID, taker.ID
	}
	emit(&ob.out, ob.Trades, trade)
	ob.report(taker, trade.ID, now)
	ob.report(maker, trade.ID, now)
	ob.l2(maker.Side, level, now)

	if maker.Qty == 0 {
		ob.releaseOrder(maker)
	}
}

// rest adds o to its own side of the book, behind existing orders at its price.
func (ob *OrderBook) rest(o *Order, now int64) {
	levels := ob.own(o.Side)
	ob.probe.Price = o.Price
	level, ok := levels.Get(&ob.probe)
	if !ok {
		level = &PriceLevel{Price: o.Price}
		levels.Set(level)
	}
	level.push(o)
	*ob.restingQty(o.Side) += o.Qty
	ob.orders[o.ID] = o
	ob.l2(o.Side, level, now)
}

// removeResting takes o out of its queue and the ID index, deleting its price
// level if that leaves it empty.
func (ob *OrderBook) removeResting(o *Order) {
	level := o.level
	level.unlink(o)
	*ob.restingQty(o.Side) -= o.Qty
	delete(ob.orders, o.ID)
	if level.Count == 0 {
		ob.own(o.Side).Delete(level)
	}
}

func (ob *OrderBook) report(o *Order, tradeID uint64, now int64) {
	emit(&ob.out, ob.ExecRpts, ExecutionReport{
		OrderID:   o.ID,
		Symbol:    ob.symbol,
		Side:      o.Side,
		Type:      o.Type,
		Status:    o.Status,
		Price:     o.Price,
		Qty:       o.Qty,
		FilledQty: o.filledQty(),
		AvgFillPx: o.avgFillPx(),
		Timestamp: now,
		TradeID:   tradeID,
	})
}

func (ob *OrderBook) l2(side Side, level *PriceLevel, now int64) {
	emit(&ob.out, ob.L2Updates, L2Update{
		Symbol:    ob.symbol,
		Side:      side,
		Price:     level.Price,
		Qty:       level.TotalQty,
		Count:     level.Count,
		Timestamp: now,
	})
}
