package api

import (
	"sync"

	"github.com/wielandtech-labs/exchange-sim/engine"
)

const orderShards = 64

// order is what the API remembers about an order. The engine only knows live
// orders, and only within a symbol, so this is what serves status queries and
// lets a cancel name nothing but an ID.
type order struct {
	id        uint64
	symbol    string
	side      engine.Side
	typ       engine.OrderType
	price     int64
	qty       int64 // Original
	status    engine.OrderStatus
	filledQty int64
	avgFillPx int64
	timestamp int64 // UnixNano at receipt

	owner *wsConn // Receives the order's reports; nil for REST orders and once terminal
}

// orderStore tracks every live order and a bounded number of terminal ones. It
// is sharded by ID so that concurrent submitters rarely contend.
type orderStore struct {
	shards [orderShards]orderShard
}

type orderShard struct {
	mu     sync.Mutex
	orders map[uint64]*order

	// Ring of the terminal orders still held, oldest at next once full.
	terminal []uint64
	next     int
	limit    int
}

// newOrderStore keeps about history terminal orders before forgetting the oldest.
func newOrderStore(history int) *orderStore {
	s := &orderStore{}
	for i := range s.shards {
		s.shards[i].orders = make(map[uint64]*order)
		s.shards[i].limit = max(1, history/orderShards)
	}
	return s
}

func (s *orderStore) shard(id uint64) *orderShard { return &s.shards[id%orderShards] }

// add must happen before the order is submitted, so that its first execution
// report finds it.
func (s *orderStore) add(o order) {
	sh := s.shard(o.id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.orders[o.id] = &o
}

// remove forgets an order that the engine did not accept.
func (s *orderStore) remove(id uint64) {
	sh := s.shard(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	delete(sh.orders, id)
}

func (s *orderStore) get(id uint64) (order, bool) {
	sh := s.shard(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	o, ok := sh.orders[id]
	if !ok {
		return order{}, false
	}
	return *o, true
}

// apply records an execution report and returns the connection to notify, if any.
func (s *orderStore) apply(r engine.ExecutionReport) *wsConn {
	sh := s.shard(r.OrderID)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	o, ok := sh.orders[r.OrderID]
	if !ok {
		return nil
	}
	o.status, o.filledQty, o.avgFillPx = r.Status, r.FilledQty, r.AvgFillPx
	owner := o.owner
	switch r.Status {
	case engine.Filled, engine.Canceled, engine.Rejected:
		o.owner = nil // Lets a closed connection be collected.
		sh.retire(r.OrderID)
	}
	return owner
}

func (sh *orderShard) retire(id uint64) {
	if len(sh.terminal) < sh.limit {
		sh.terminal = append(sh.terminal, id)
		return
	}
	delete(sh.orders, sh.terminal[sh.next])
	sh.terminal[sh.next] = id
	sh.next = (sh.next + 1) % sh.limit
}
