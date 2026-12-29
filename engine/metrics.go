package engine

import (
	"errors"
	"math"

	"github.com/prometheus/client_golang/prometheus"
)

// matcherMetrics holds one symbol's metric children. They are resolved up front
// because looking up a labeled child takes a lock, while updating one is atomic.
type matcherMetrics struct {
	matchLatency prometheus.Observer
	orderCount   [Sell + 1][FOK + 1][Rejected + 1]prometheus.Counter
	trades       prometheus.Counter
	bids, asks   sideMetrics
}

// sideMetrics describes one side of a book.
type sideMetrics struct {
	depth    prometheus.Gauge
	totalQty prometheus.Gauge
	best     prometheus.Gauge
}

// set updates the gauges. An empty side has no best price, which NaN expresses
// and 0 would not: it would show up as a huge spread.
func (m *sideMetrics) set(levels int, totalQty, bestPrice int64) {
	m.depth.Set(float64(levels))
	m.totalQty.Set(float64(totalQty))
	if levels == 0 {
		m.best.Set(math.NaN())
	} else {
		m.best.Set(PriceToFloat(bestPrice))
	}
}

// newMatcherMetrics registers the engine metrics with reg, sharing collectors
// that an earlier matcher already registered. A nil reg leaves them unexported.
// inboxLen is called on every scrape, which keeps it off the matching path.
func newMatcherMetrics(symbol string, reg prometheus.Registerer, inboxLen func() int) *matcherMetrics {
	latency := registerOrReuse(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "exchange_matching_latency_nanoseconds",
		Help:    "Time to process one matcher request, in nanoseconds.",
		Buckets: []float64{100, 500, 1000, 5000, 10000, 50000, 100000},
	}, []string{"symbol"}))
	orders := registerOrReuse(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "exchange_orders_total",
		Help: "Orders processed, by status immediately after processing.",
	}, []string{"symbol", "side", "type", "status"}))
	depth := registerOrReuse(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "exchange_book_depth",
		Help: "Number of price levels in the book.",
	}, []string{"symbol", "side"}))
	trades := registerOrReuse(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "exchange_trades_total",
		Help: "Trades executed.",
	}, []string{"symbol"}))
	totalQty := registerOrReuse(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "exchange_book_total_qty",
		Help: "Total resting quantity in the book.",
	}, []string{"symbol", "side"}))
	best := registerOrReuse(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "exchange_best_price",
		Help: "Best bid (side=buy) or ask (side=sell) price; NaN while that side is empty.",
	}, []string{"symbol", "side"}))
	registerOrReuse(reg, prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "exchange_inbox_length",
		Help:        "Requests waiting in the matcher's inbox.",
		ConstLabels: prometheus.Labels{"symbol": symbol},
	}, func() float64 { return float64(inboxLen()) }))

	side := func(s Side) sideMetrics {
		m := sideMetrics{
			depth:    depth.WithLabelValues(symbol, s.String()),
			totalQty: totalQty.WithLabelValues(symbol, s.String()),
			best:     best.WithLabelValues(symbol, s.String()),
		}
		m.set(0, 0, 0)
		return m
	}
	m := &matcherMetrics{
		matchLatency: latency.WithLabelValues(symbol),
		trades:       trades.WithLabelValues(symbol),
		bids:         side(Buy),
		asks:         side(Sell),
	}
	for side := Buy; side <= Sell; side++ {
		for typ := Limit; typ <= FOK; typ++ {
			for status := New; status <= Rejected; status++ {
				m.orderCount[side][typ][status] = orders.WithLabelValues(
					symbol, side.String(), typ.String(), status.String())
			}
		}
	}
	return m
}

// countOrder ignores orders whose side or type is not a known value.
func (m *matcherMetrics) countOrder(side Side, typ OrderType, status OrderStatus) {
	if side < Buy || side > Sell || typ < Limit || typ > FOK {
		return
	}
	m.orderCount[side][typ][status].Inc()
}

// registerOrReuse panics on a conflicting registration, as MustRegister does,
// since that is a programming error.
func registerOrReuse[C prometheus.Collector](reg prometheus.Registerer, c C) C {
	if reg == nil {
		return c
	}
	if err := reg.Register(c); err != nil {
		var dup prometheus.AlreadyRegisteredError
		if errors.As(err, &dup) {
			if existing, ok := dup.ExistingCollector.(C); ok {
				return existing
			}
		}
		panic(err)
	}
	return c
}
