// Package loadtest generates order flow against an exchange and measures how
// long the exchange takes to answer.
//
// Every worker is a closed loop: it sends a request, waits for the answer, then
// sends its next one when that is due. Reported latencies are corrected for the
// coordinated omission this causes; see recorder.
package loadtest

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/wielandtech-labs/exchange-sim/engine"
)

const maxQty = 100 // Order quantities are uniform in [1, maxQty].

// GeneratorConfig describes the order flow of one run.
type GeneratorConfig struct {
	Symbols         []string
	OrdersPerSecond float64 // Target arrival rate over all workers; 0 sends as fast as possible
	Duration        time.Duration
	OrderMix        OrderMix   // Probability distribution
	PriceModel      PriceModel // How prices are generated
	Workers         int        // Concurrent sender goroutines
	Seed            uint64     // Makes each worker's random choices repeatable
}

// OrderMix is the probability of each kind of request. The three sum to 1.
type OrderMix struct {
	LimitPct  float64 // e.g., 0.60
	MarketPct float64 // e.g., 0.20
	CancelPct float64 // e.g., 0.20
}

// PriceModel determines limit prices. They are uniform between Spread ticks on
// the passive side of the mid and Spread/5 on the aggressive side. That makes
// about a sixth of them cross the mid, at which the default OrderMix removes
// resting orders about as fast as it adds them: the book neither drains, which
// would leave nothing to cancel, nor grows without bound.
type PriceModel struct {
	BasePrice  float64 // Starting mid price (e.g., 100.00)
	TickSize   float64 // Min price increment (e.g., 0.01)
	Spread     int     // Ticks wide for limit orders (e.g., 10 = place within 10 ticks of mid)
	Volatility float64 // Standard deviation of the mid price's random walk per order, in price units
}

// DefaultConfig returns the flow that the specified benchmarks use, at 100,000
// orders per second in one symbol.
func DefaultConfig() GeneratorConfig {
	return GeneratorConfig{
		Symbols:         []string{"AAPL"},
		OrdersPerSecond: 100_000,
		Duration:        time.Minute,
		OrderMix:        OrderMix{LimitPct: 0.60, MarketPct: 0.20, CancelPct: 0.20},
		PriceModel:      PriceModel{BasePrice: 100, TickSize: 0.01, Spread: 10, Volatility: 0.001},
		Workers:         64,
		Seed:            1,
	}
}

func (c GeneratorConfig) validate() error {
	var errs []error
	check := func(ok bool, msg string) {
		if !ok {
			errs = append(errs, errors.New(msg))
		}
	}
	check(len(c.Symbols) > 0, "at least one symbol is required")
	check(c.OrdersPerSecond >= 0 && !math.IsInf(c.OrdersPerSecond, 0), "rate must be a number of at least 0")
	check(c.Duration > 0, "duration must be positive")
	check(c.Workers > 0, "at least one worker is required")

	m := c.OrderMix
	check(m.LimitPct >= 0 && m.MarketPct >= 0 && m.CancelPct >= 0 &&
		math.Abs(m.LimitPct+m.MarketPct+m.CancelPct-1) < 1e-9, "order mix must be non-negative and sum to 1")

	p := c.PriceModel
	tick := engine.PriceFromFloat(p.TickSize)
	check(tick > 0, "tick size must be at least 0.0001")
	check(p.Spread >= 0, "spread must not be negative")
	check(p.Volatility >= 0 && !math.IsInf(p.Volatility, 0), "volatility must be a number of at least 0")
	check(p.BasePrice < 1e12 && p.BasePrice > float64(p.Spread+1)*p.TickSize,
		"base price must exceed the spread, so that prices stay positive")
	return errors.Join(errs...)
}

// expectedInterval is the mean time between one worker's requests.
func (c GeneratorConfig) expectedInterval() time.Duration {
	if c.OrdersPerSecond == 0 {
		return 0
	}
	return time.Duration(float64(c.Workers) / c.OrdersPerSecond * float64(time.Second))
}

// requestKind is what a request asks for.
type requestKind uint8

const (
	limitOrder requestKind = iota
	marketOrder
	cancelOrder
	requestKinds // Number of kinds
)

func (k requestKind) orderType() engine.OrderType {
	if k == marketOrder {
		return engine.Market
	}
	return engine.Limit
}

// request is one message to the exchange.
type request struct {
	kind   requestKind
	symbol string
	side   engine.Side
	price  int64 // Limit orders only
	qty    int64

	orderID uint64 // The order to cancel
}

// market holds each symbol's mid price. All workers share it, since otherwise
// their walks would drift apart and every order would cross.
type market struct {
	model PriceModel
	mids  []atomic.Uint64 // Bits of a float64, in price units
}

func newMarket(symbols int, model PriceModel) *market {
	m := &market{model: model, mids: make([]atomic.Uint64, symbols)}
	for i := range m.mids {
		m.mids[i].Store(math.Float64bits(model.BasePrice))
	}
	return m
}

// step moves a symbol's mid by one step of its random walk and returns it. The
// walk reflects off a floor that keeps every limit price positive.
func (m *market) step(symbol int, rng *rand.Rand) float64 {
	delta := rng.NormFloat64() * m.model.Volatility
	floor := float64(m.model.Spread+1) * m.model.TickSize
	for {
		old := m.mids[symbol].Load()
		mid := math.Float64frombits(old) + delta
		if mid < floor {
			mid = 2*floor - mid
		}
		if m.mids[symbol].CompareAndSwap(old, math.Float64bits(mid)) {
			return mid
		}
	}
}

// generator draws one worker's requests. It is not safe for concurrent use.
type generator struct {
	cfg    GeneratorConfig
	rate   float64 // This worker's arrivals per second
	tick   int64
	market *market
	rng    *rand.Rand
}

func newGenerator(cfg GeneratorConfig, m *market, worker int) *generator {
	return &generator{
		cfg:    cfg,
		rate:   cfg.OrdersPerSecond / float64(cfg.Workers),
		tick:   engine.PriceFromFloat(cfg.PriceModel.TickSize),
		market: m,
		rng:    rand.New(rand.NewPCG(cfg.Seed, uint64(worker))),
	}
}

// interarrival draws the time until the worker's next request. Exponential gaps
// make the arrivals a Poisson process, and so is the sum over all workers.
func (g *generator) interarrival() time.Duration {
	if g.rate == 0 {
		return 0
	}
	return time.Duration(-math.Log(1-g.rng.Float64()) / g.rate * float64(time.Second))
}

// next draws a request. A cancel picks one of the worker's own resting orders,
// and becomes a limit order if there are none.
func (g *generator) next(live *tracker) request {
	kind, p := limitOrder, g.rng.Float64()
	switch mix := g.cfg.OrderMix; {
	case p < mix.CancelPct:
		if id, symbol, ok := live.pick(g.rng); ok {
			return request{kind: cancelOrder, symbol: symbol, orderID: id}
		}
	case p < mix.CancelPct+mix.MarketPct:
		kind = marketOrder
	}

	i := g.rng.IntN(len(g.cfg.Symbols))
	r := request{
		kind:   kind,
		symbol: g.cfg.Symbols[i],
		side:   engine.Side(1 + g.rng.IntN(2)),
		qty:    1 + g.rng.Int64N(maxQty),
	}
	mid := g.market.step(i, g.rng)
	if kind == limitOrder {
		passive := int64(g.cfg.PriceModel.Spread)
		aggressive := passive / 5
		offset := g.rng.Int64N(passive+aggressive+1) - passive
		if r.side == engine.Sell {
			offset = -offset
		}
		r.price = (int64(math.Round(mid/g.cfg.PriceModel.TickSize)) + offset) * g.tick
	}
	return r
}

func (k requestKind) String() string {
	switch k {
	case limitOrder:
		return "limit"
	case marketOrder:
		return "market"
	case cancelOrder:
		return "cancel"
	default:
		return fmt.Sprintf("requestKind(%d)", uint8(k))
	}
}
