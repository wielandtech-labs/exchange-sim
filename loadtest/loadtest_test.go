package loadtest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wielandtech-labs/exchange-sim/api"
	"github.com/wielandtech-labs/exchange-sim/engine"
	"github.com/wielandtech-labs/exchange-sim/feed"
)

func testConfig() GeneratorConfig {
	cfg := DefaultConfig()
	cfg.Symbols = []string{"AAPL", "MSFT"}
	cfg.OrdersPerSecond = 2000
	cfg.Duration = 300 * time.Millisecond
	cfg.Workers = 8
	return cfg
}

func TestValidate(t *testing.T) {
	for _, name := range ScenarioNames() {
		cfg, err := Scenario(name)
		require.NoError(t, err)
		assert.NoError(t, cfg.validate(), name)
	}
	_, err := Scenario("nope")
	assert.ErrorContains(t, err, "single-symbol")

	bad := map[string]func(*GeneratorConfig){
		"symbol":     func(c *GeneratorConfig) { c.Symbols = nil },
		"rate":       func(c *GeneratorConfig) { c.OrdersPerSecond = math.NaN() },
		"duration":   func(c *GeneratorConfig) { c.Duration = 0 },
		"worker":     func(c *GeneratorConfig) { c.Workers = 0 },
		"mix":        func(c *GeneratorConfig) { c.OrderMix.LimitPct = 0.5 },
		"tick":       func(c *GeneratorConfig) { c.PriceModel.TickSize = 0.00001 },
		"spread":     func(c *GeneratorConfig) { c.PriceModel.Spread = -1 },
		"volatility": func(c *GeneratorConfig) { c.PriceModel.Volatility = -1 },
		"base price": func(c *GeneratorConfig) { c.PriceModel.BasePrice = 0.1 },
	}
	for want, change := range bad {
		cfg := testConfig()
		change(&cfg)
		_, err := Run(context.Background(), cfg, nil)
		assert.ErrorContains(t, err, want)
	}
}

func TestInterarrivalIsPoisson(t *testing.T) {
	cfg := testConfig()
	g := newGenerator(cfg, newMarket(2, cfg.PriceModel), 0)
	const n = 200_000
	var sum, squares float64
	for range n {
		d := g.interarrival().Seconds()
		sum += d
		squares += d * d
	}
	mean := sum / n
	want := float64(cfg.Workers) / cfg.OrdersPerSecond
	assert.InEpsilon(t, want, mean, 0.02)
	// An exponential distribution's standard deviation equals its mean.
	assert.InEpsilon(t, want, math.Sqrt(squares/n-mean*mean), 0.02)

	cfg.OrdersPerSecond = 0
	assert.Zero(t, newGenerator(cfg, newMarket(2, cfg.PriceModel), 0).interarrival())
}

func TestGeneratorFollowsMixAndPriceModel(t *testing.T) {
	cfg := testConfig()
	cfg.PriceModel.Volatility = 0
	g := newGenerator(cfg, newMarket(2, cfg.PriceModel), 0)
	live := newTracker()
	live.begin(request{kind: limitOrder, symbol: "MSFT"})
	live.report(7, engine.New, time.Now())

	const n = 100_000
	var kinds [requestKinds]int
	lo, hi := map[engine.Side]int64{}, map[engine.Side]int64{}
	for range n {
		r := g.next(live)
		kinds[r.kind]++
		if r.kind == cancelOrder {
			assert.Equal(t, request{kind: cancelOrder, symbol: "MSFT", orderID: 7}, r)
			continue
		}
		assert.Contains(t, cfg.Symbols, r.symbol)
		assert.True(t, r.qty >= 1 && r.qty <= maxQty)
		if r.kind == limitOrder {
			if lo[r.side] == 0 {
				lo[r.side] = r.price
			}
			lo[r.side], hi[r.side] = min(lo[r.side], r.price), max(hi[r.side], r.price)
		}
	}
	assert.InDelta(t, 0.6, float64(kinds[limitOrder])/n, 0.01)
	assert.InDelta(t, 0.2, float64(kinds[marketOrder])/n, 0.01)
	assert.InDelta(t, 0.2, float64(kinds[cancelOrder])/n, 0.01)
	// 10 ticks passive to 2 ticks aggressive around 100.00.
	assert.Equal(t, map[engine.Side]int64{engine.Buy: 999_000, engine.Sell: 999_800}, lo)
	assert.Equal(t, map[engine.Side]int64{engine.Buy: 1_000_200, engine.Sell: 1_001_000}, hi)

	// With nothing to cancel, a cancel becomes a limit order.
	cfg.OrderMix = OrderMix{CancelPct: 1}
	assert.Equal(t, limitOrder, newGenerator(cfg, newMarket(2, cfg.PriceModel), 0).next(newTracker()).kind)
}

func TestPricesStayPositive(t *testing.T) {
	cfg := testConfig()
	cfg.OrderMix = OrderMix{LimitPct: 1}
	cfg.PriceModel = PriceModel{BasePrice: 0.2, TickSize: 0.01, Spread: 10, Volatility: 0.05}
	g := newGenerator(cfg, newMarket(2, cfg.PriceModel), 0)
	for range 100_000 {
		require.Positive(t, g.next(newTracker()).price)
	}
}

func TestTracker(t *testing.T) {
	tr := newTracker()
	rng := rand.New(rand.NewPCG(1, 1))
	at := time.Now()
	expect := func(want result) {
		t.Helper()
		require.Len(t, tr.answers, 1)
		assert.Equal(t, answer{want, at}, <-tr.answers)
	}

	tr.begin(request{kind: limitOrder, symbol: "AAPL"})
	tr.report(10, engine.New, at)
	expect(accepted)

	// A fill of the resting order does not answer the request that is outstanding.
	tr.begin(request{kind: marketOrder, symbol: "AAPL"})
	tr.report(10, engine.PartiallyFilled, at)
	assert.Empty(t, tr.answers)
	tr.report(12, engine.Rejected, at)
	expect(rejected)

	id, symbol, ok := tr.pick(rng)
	assert.True(t, ok)
	assert.Equal(t, uint64(10), id)
	assert.Equal(t, "AAPL", symbol)

	tr.begin(request{kind: cancelOrder, orderID: 10})
	tr.report(10, engine.Canceled, at)
	expect(accepted)
	_, _, ok = tr.pick(rng)
	assert.False(t, ok, "a canceled order is no longer live")

	// The order fills while its cancel is under way.
	tr.begin(request{kind: limitOrder, symbol: "AAPL"})
	tr.report(13, engine.New, at)
	expect(accepted)
	tr.begin(request{kind: cancelOrder, orderID: 13})
	tr.report(13, engine.Filled, at)
	assert.Empty(t, tr.answers)
	assert.True(t, tr.notFound(at))
	expect(tooLate)
	assert.False(t, tr.notFound(at), "nothing is outstanding")
}

func TestRecorderCorrectsCoordinatedOmission(t *testing.T) {
	r := newRecorder(time.Millisecond)
	for range 99 {
		require.NoError(t, r.record(limitOrder, accepted, 100*time.Microsecond))
	}
	// A 100 ms stall, during which 99 more requests were due.
	require.NoError(t, r.record(cancelOrder, tooLate, 100*time.Millisecond))

	assert.EqualValues(t, 100, r.raw.TotalCount())
	assert.InEpsilon(t, 100*time.Microsecond, r.raw.ValueAtPercentile(95), 0.01)
	assert.EqualValues(t, 199, r.corrected.TotalCount())
	assert.InEpsilon(t, 90*time.Millisecond, r.corrected.ValueAtPercentile(95), 0.02)

	sum := newRecorder(time.Millisecond)
	sum.merge(r)
	sum.merge(r)
	assert.EqualValues(t, 398, sum.corrected.TotalCount())
	assert.EqualValues(t, 198, sum.counts[limitOrder][accepted])
	assert.EqualValues(t, 2, sum.counts[cancelOrder][tooLate])

	unlimited := newRecorder(0)
	require.NoError(t, unlimited.record(limitOrder, accepted, time.Second))
	assert.EqualValues(t, 1, unlimited.corrected.TotalCount())
}

func TestParseStats(t *testing.T) {
	const text = `# HELP exchange_trades_total Trades executed.
exchange_trades_total{symbol="AAPL"} 5
exchange_trades_total{symbol="MSFT"} 1.5e+06
exchange_matching_latency_nanoseconds_bucket{symbol="AAPL",le="1000"} 3
exchange_matching_latency_nanoseconds_bucket{symbol="MSFT",le="1000"} 4
exchange_matching_latency_nanoseconds_bucket{symbol="MSFT",le="+Inf"} 9
exchange_matching_latency_nanoseconds_count{symbol="AAPL"} 3
exchange_matching_latency_nanoseconds_count{symbol="MSFT"} 9
exchange_best_price{symbol="AAPL",side="buy"} NaN
exchange_gc_pause_seconds{quantile="0.5"} 1e-05
exchange_gc_pause_seconds{quantile="1"} 0.0004
exchange_gc_pause_seconds_sum 0.002
exchange_gc_pause_seconds_count 12
`
	s, err := parseStats(strings.NewReader(text))
	require.NoError(t, err)
	assert.Equal(t, &serverStats{
		trades: 1_500_005, requests: 12, within: map[float64]int64{1000: 7},
		gcCount: 12, gcTotal: 2 * time.Millisecond, gcMax: 400 * time.Microsecond,
	}, s)

	_, err = parseStats(strings.NewReader("go_goroutines 5\n"))
	assert.ErrorContains(t, err, "metrics URL")
}

func TestReportText(t *testing.T) {
	cfg := testConfig()
	cfg.OrdersPerSecond = 100_000
	rec := newRecorder(cfg.expectedInterval())
	for range 1234 {
		require.NoError(t, rec.record(limitOrder, accepted, 2100*time.Nanosecond))
	}
	require.NoError(t, rec.record(marketOrder, rejected, 2100*time.Nanosecond))
	before := &serverStats{trades: 10, requests: 100, within: map[float64]int64{5000: 100, 10000: 100}, gcCount: 1, gcTotal: time.Millisecond}
	after := &serverStats{trades: 2_000_010, requests: 200, within: map[float64]int64{5000: 150, 10000: 199}, gcCount: 3, gcTotal: 3 * time.Millisecond, gcMax: time.Millisecond}
	r := newReport(cfg, "WebSocket", time.Second, rec, before, after, 1500*time.Microsecond)

	var text bytes.Buffer
	require.NoError(t, r.WriteText(&text))
	for _, want := range []string{
		"=== Exchange-Sim Benchmark Report ===\n",
		"Orders submitted: 1,235 (1,234 limit, 1 market, 0 cancel)\n",
		"Orders/sec:       1,235 (target: 100,000)\n",
		"Trades executed:  2,000,000\n",
		"  p999:      2.1 us\n",
		"  within      5.0 us  50.0000%\n  within     10.0 us  99.0000%\n",
		"  Pauses:    2\n  Total:     2.00 ms\n  Max pause: 1.50 ms\n",
	} {
		assert.Contains(t, text.String(), want)
	}
}

// checkReport verifies what must hold for any successful run.
func checkReport(t *testing.T, cfg GeneratorConfig, r *Report) {
	t.Helper()
	assert.InEpsilon(t, cfg.OrdersPerSecond, r.OrdersPerSecond, 0.35)
	assert.Equal(t, r.Orders, r.Limits+r.Markets+r.Cancels)
	assert.Positive(t, r.Limits)
	assert.Positive(t, r.Markets)
	assert.Positive(t, r.Cancels)
	assert.Positive(t, r.Latency.P50)
	assert.LessOrEqual(t, r.Uncorrected.P50, r.Latency.Max)
	require.NotNil(t, r.Exchange)
	assert.Positive(t, r.Exchange.Trades)
	assert.NotEmpty(t, r.Exchange.Matching)

	var out bytes.Buffer
	require.NoError(t, r.WriteJSON(&out))
	var back Report
	require.NoError(t, json.Unmarshal(out.Bytes(), &back))
	assert.Equal(t, *r, back)
}

func TestRunAgainstEngine(t *testing.T) {
	cfg := testConfig()
	target := NewEngineTarget(cfg.Symbols, cfg.Workers)
	defer target.Close()
	r, err := Run(context.Background(), cfg, target)
	require.NoError(t, err)
	checkReport(t, cfg, r)

	cfg.Workers++
	_, err = Run(context.Background(), cfg, target)
	assert.ErrorContains(t, err, "8 sessions")
}

// startServer runs the whole exchange server except for its runtime metrics,
// which belong to the command.
func startServer(t *testing.T, cfg GeneratorConfig) (url string, srv *api.Server) {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewSummary(prometheus.SummaryOpts{Name: gcMetric}))
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ex := engine.NewExchange(cfg.Symbols, engine.ExchangeConfig{Registerer: reg, Logger: log})
	hub := feed.NewHub(ex.Symbols(), log)
	srv = api.NewServer(ex, hub, api.Config{
		// Fewer than the workers, to cover retries of refused connections.
		RateLimitBurst: 4,
		Metrics:        promhttp.HandlerFor(reg, promhttp.HandlerOpts{}),
		Logger:         log,
	})
	go hub.Run(ex.Trades(), ex.L2Updates())
	go srv.Run()
	ex.Start(context.Background())
	web := httptest.NewServer(srv)
	t.Cleanup(func() {
		srv.Close()
		web.Close()
		ex.Stop()
	})
	return web.URL, srv
}

func TestRunAgainstServer(t *testing.T) {
	cfg := testConfig()
	url, _ := startServer(t, cfg)
	target, err := NewWebSocketTarget(url, url+"/metrics")
	require.NoError(t, err)
	symbols, err := target.Symbols(context.Background())
	require.NoError(t, err)
	assert.Equal(t, cfg.Symbols, symbols)
	r, err := Run(context.Background(), cfg, target)
	require.NoError(t, err)
	checkReport(t, cfg, r)

	target, err = NewWebSocketTarget(url, "")
	require.NoError(t, err)
	r, err = Run(context.Background(), cfg, target)
	require.NoError(t, err)
	assert.Nil(t, r.Exchange)

	cfg.Symbols = []string{"NOPE"}
	_, err = Run(context.Background(), cfg, target)
	assert.ErrorContains(t, err, "unknown_symbol")
}

func TestRunFailsWhenServerGoesAway(t *testing.T) {
	cfg := testConfig()
	cfg.Duration = 30 * time.Second
	url, srv := startServer(t, cfg)
	target, err := NewWebSocketTarget(url, "")
	require.NoError(t, err)
	time.AfterFunc(100*time.Millisecond, srv.Close)
	start := time.Now()
	_, err = Run(context.Background(), cfg, target)
	assert.ErrorContains(t, err, "order connection")
	assert.Less(t, time.Since(start), 10*time.Second)
}

func TestRunStopsWhenCanceled(t *testing.T) {
	cfg := testConfig()
	cfg.Duration = 30 * time.Second
	target := NewEngineTarget(cfg.Symbols, cfg.Workers)
	defer target.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := Run(ctx, cfg, target)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestNewWebSocketTargetRejectsBadURL(t *testing.T) {
	for _, u := range []string{"localhost:8080", "ftp://x", "http://", "::"} {
		_, err := NewWebSocketTarget(u, "")
		assert.Error(t, err, u)
	}
}
