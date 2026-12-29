package loadtest

import (
	"math/rand/v2"
	"sync"
	"time"

	"github.com/wielandtech-labs/exchange-sim/engine"
)

// result is how the exchange answered a request.
type result uint8

const (
	accepted result = iota
	rejected        // Answered with a rejection, e.g. a market order on an empty book
	tooLate         // A cancel for an order that had just been filled
	results         // Number of results
)

// answer is the exchange's first response to a request.
type answer struct {
	result result
	at     time.Time
}

// tracker follows one worker's orders. The worker has at most one request
// outstanding, which is how reports are matched to requests: they carry no
// client-chosen ID. Order IDs only increase within a session, so a report for a
// higher ID than any before answers the outstanding order, and reports for lower
// IDs are fills of orders that were already resting.
//
// It is safe for concurrent use by the worker and whoever delivers its reports.
type tracker struct {
	answers chan answer // Buffered, so that delivering an answer never blocks

	mu      sync.Mutex
	pending bool // A request is unanswered
	req     request
	lastID  uint64 // Highest order ID reported so far

	live  []liveOrder // Resting orders, unordered so that removal is O(1)
	index map[uint64]int
}

type liveOrder struct {
	id     uint64
	symbol string
}

func newTracker() *tracker {
	return &tracker{answers: make(chan answer, 1), index: make(map[uint64]int)}
}

// begin must be called before a request is sent.
func (t *tracker) begin(r request) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pending, t.req = true, r
}

// report handles an execution report received at the given time.
func (t *tracker) report(id uint64, status engine.OrderStatus, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	terminal := status == engine.Filled || status == engine.Canceled || status == engine.Rejected
	if terminal {
		t.remove(id)
	}

	switch {
	case id > t.lastID:
		t.lastID = id
		if t.pending && t.req.kind != cancelOrder {
			if t.req.kind == limitOrder && !terminal {
				t.index[id] = len(t.live)
				t.live = append(t.live, liveOrder{id, t.req.symbol})
			}
			res := accepted
			if status == engine.Rejected {
				res = rejected
			}
			t.answer(res, at)
		}
	case t.pending && t.req.kind == cancelOrder && id == t.req.orderID && status == engine.Canceled:
		t.answer(accepted, at)
	}
}

// notFound handles the refusal of a cancel. It reports false if no cancel is
// outstanding.
func (t *tracker) notFound(at time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.pending || t.req.kind != cancelOrder {
		return false
	}
	t.remove(t.req.orderID)
	t.answer(tooLate, at)
	return true
}

func (t *tracker) answer(res result, at time.Time) {
	t.pending = false
	t.answers <- answer{res, at}
}

func (t *tracker) remove(id uint64) {
	i, ok := t.index[id]
	if !ok {
		return
	}
	last := len(t.live) - 1
	t.live[i] = t.live[last]
	t.index[t.live[i].id] = i
	t.live = t.live[:last]
	delete(t.index, id)
}

// pick returns a random resting order.
func (t *tracker) pick(rng *rand.Rand) (id uint64, symbol string, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.live) == 0 {
		return 0, "", false
	}
	o := t.live[rng.IntN(len(t.live))]
	return o.id, o.symbol, true
}
