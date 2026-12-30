package engine

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// publishEvery bounds how many requests a scrape can lag behind a busy matcher.
const publishEvery = 64

// latencyBuckets are the histogram's inclusive upper bounds, in nanoseconds.
var latencyBuckets = [...]int64{100, 500, 1000, 5000, 10000, 50000, 100000}

// cell is a value that the matching goroutine updates with plain writes and
// publishes now and then for scrapes to read. An atomic write costs several
// nanoseconds, and a request changes about ten values.
type cell struct {
	v         int64 // Owned by the matching goroutine
	published atomic.Int64
}

// publish skips the atomic write if the value has not changed.
func (c *cell) publish() {
	if c.published.Load() != c.v {
		c.published.Store(c.v)
	}
}

// matcherMetrics collects one symbol's metrics. Only the matching goroutine
// updates it, while Collect may run on any goroutine and sees published values.
type matcherMetrics struct {
	latency     [len(latencyBuckets) + 1]cell // Not cumulative; the last is +Inf
	latencySum  cell
	orders      [Sell + 1][FOK + 1][Rejected + 1]cell
	trades      cell
	bids, asks  sideMetrics
	unpublished int // Requests since the last publish

	inboxLen func() int // Read on scrape
	desc     metricDescs
}

// sideMetrics describes one side of a book. best is 0 while the side is empty,
// which no resting order's price can be.
type sideMetrics struct {
	depth, totalQty, best cell
}

func (s *sideMetrics) publish(levels int, totalQty, best int64) {
	s.depth.v, s.totalQty.v, s.best.v = int64(levels), totalQty, best
	s.depth.publish()
	s.totalQty.publish()
	s.best.publish()
}

type metricDescs struct {
	latency, orders, trades, depth, totalQty, best, inbox *prometheus.Desc
}

// newMatcherMetrics registers the engine metrics for symbol with reg, and panics
// if reg already has them. A nil reg leaves them unexported.
func newMatcherMetrics(symbol string, reg prometheus.Registerer, inboxLen func() int) *matcherMetrics {
	desc := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(name, help, labels, prometheus.Labels{"symbol": symbol})
	}
	m := &matcherMetrics{
		inboxLen: inboxLen,
		desc: metricDescs{
			latency:  desc("exchange_matching_latency_nanoseconds", "Time to process one matcher request, in nanoseconds."),
			orders:   desc("exchange_orders_total", "Orders processed, by status immediately after processing.", "side", "type", "status"),
			trades:   desc("exchange_trades_total", "Trades executed."),
			depth:    desc("exchange_book_depth", "Number of price levels in the book.", "side"),
			totalQty: desc("exchange_book_total_qty", "Total resting quantity in the book.", "side"),
			best:     desc("exchange_best_price", "Best bid (side=buy) or ask (side=sell) price; NaN while that side is empty.", "side"),
			inbox:    desc("exchange_inbox_length", "Requests waiting in the matcher's inbox."),
		},
	}
	if reg != nil {
		reg.MustRegister(m)
	}
	return m
}

func (m *matcherMetrics) observeLatency(d time.Duration) {
	ns := d.Nanoseconds()
	i := 0
	for i < len(latencyBuckets) && ns > latencyBuckets[i] {
		i++
	}
	m.latency[i].v++
	m.latencySum.v += ns
}

// countOrder ignores orders whose side or type is not a known value.
func (m *matcherMetrics) countOrder(side Side, typ OrderType, status OrderStatus) {
	if side < Buy || side > Sell || typ < Limit || typ > FOK {
		return
	}
	m.orders[side][typ][status].v++
}

// publish makes everything recorded so far, and the state of book, visible to
// scrapes.
func (m *matcherMetrics) publish(book *OrderBook) {
	m.unpublished = 0
	for i := range m.latency {
		m.latency[i].publish()
	}
	m.latencySum.publish()
	for side := Buy; side <= Sell; side++ {
		for typ := Limit; typ <= FOK; typ++ {
			for status := New; status <= Rejected; status++ {
				m.orders[side][typ][status].publish()
			}
		}
	}
	m.trades.v = int64(book.tradeSeq)
	m.trades.publish()
	bid, _ := book.BestBid()
	ask, _ := book.BestAsk()
	m.bids.publish(book.bids.Len(), book.bidQty, bid)
	m.asks.publish(book.asks.Len(), book.askQty, ask)
}

// Describe implements prometheus.Collector.
func (m *matcherMetrics) Describe(ch chan<- *prometheus.Desc) {
	d := &m.desc
	for _, desc := range []*prometheus.Desc{d.latency, d.orders, d.trades, d.depth, d.totalQty, d.best, d.inbox} {
		ch <- desc
	}
}

// Collect implements prometheus.Collector. A scrape that overlaps a publish can
// see some values from before it and some from after.
func (m *matcherMetrics) Collect(ch chan<- prometheus.Metric) {
	send := func(desc *prometheus.Desc, typ prometheus.ValueType, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(desc, typ, v, labels...)
	}
	value := func(c *cell) float64 { return float64(c.published.Load()) }

	// The count is derived from the buckets, so that they always agree.
	var count uint64
	buckets := make(map[float64]uint64, len(latencyBuckets))
	for i, bound := range latencyBuckets {
		count += uint64(m.latency[i].published.Load())
		buckets[float64(bound)] = count
	}
	count += uint64(m.latency[len(latencyBuckets)].published.Load())
	ch <- prometheus.MustNewConstHistogram(m.desc.latency, count, value(&m.latencySum), buckets)

	for side := Buy; side <= Sell; side++ {
		for typ := Limit; typ <= FOK; typ++ {
			for status := New; status <= Rejected; status++ {
				send(m.desc.orders, prometheus.CounterValue, value(&m.orders[side][typ][status]),
					side.String(), typ.String(), status.String())
			}
		}
		s := &m.bids
		if side == Sell {
			s = &m.asks
		}
		send(m.desc.depth, prometheus.GaugeValue, value(&s.depth), side.String())
		send(m.desc.totalQty, prometheus.GaugeValue, value(&s.totalQty), side.String())
		// An empty side has no best price, which NaN expresses and 0 would not:
		// it would show up as a huge spread.
		best := math.NaN()
		if p := s.best.published.Load(); p != 0 {
			best = PriceToFloat(p)
		}
		send(m.desc.best, prometheus.GaugeValue, best, side.String())
	}
	send(m.desc.trades, prometheus.CounterValue, value(&m.trades))
	send(m.desc.inbox, prometheus.GaugeValue, float64(m.inboxLen()))
}
