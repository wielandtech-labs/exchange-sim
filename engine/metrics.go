package engine

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
)

// matcherMetrics holds one symbol's metric children. They are resolved up front
// because looking up a labeled child takes a lock, while updating one is atomic.
type matcherMetrics struct {
	matchLatency prometheus.Observer
	orderCount   [Sell + 1][FOK + 1][Rejected + 1]prometheus.Counter
	bidDepth     prometheus.Gauge
	askDepth     prometheus.Gauge
}

// newMatcherMetrics registers the engine metrics with reg, sharing collectors
// that an earlier matcher already registered. A nil reg leaves them unexported.
func newMatcherMetrics(symbol string, reg prometheus.Registerer) *matcherMetrics {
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

	m := &matcherMetrics{
		matchLatency: latency.WithLabelValues(symbol),
		bidDepth:     depth.WithLabelValues(symbol, Buy.String()),
		askDepth:     depth.WithLabelValues(symbol, Sell.String()),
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
