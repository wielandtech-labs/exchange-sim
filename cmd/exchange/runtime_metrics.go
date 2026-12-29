package main

import (
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// registerRuntimeMetrics exports Go runtime metrics. All are read on scrape,
// without stopping the world as runtime.ReadMemStats would.
func registerRuntimeMetrics(reg prometheus.Registerer) {
	reg.MustRegister(
		gcPauses{prometheus.NewDesc("exchange_gc_pause_seconds",
			"GC pause duration. Quantiles cover the most recent pauses, up to 256.", nil, nil)},
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "exchange_goroutines",
			Help: "Number of goroutines.",
		}, func() float64 { return float64(runtime.NumGoroutine()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "exchange_alloc_bytes",
			Help: "Allocated heap bytes.",
		}, heapBytes),
	)
}

func heapBytes() float64 {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(sample)
	return float64(sample[0].Value.Uint64())
}

// gcPauses exports the runtime's own pause history as a summary.
type gcPauses struct{ desc *prometheus.Desc }

func (c gcPauses) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c gcPauses) Collect(ch chan<- prometheus.Metric) {
	stats := debug.GCStats{PauseQuantiles: make([]time.Duration, 5)}
	debug.ReadGCStats(&stats)
	quantiles := make(map[float64]float64, len(stats.PauseQuantiles))
	for i, pause := range stats.PauseQuantiles {
		quantiles[float64(i)/4] = pause.Seconds()
	}
	ch <- prometheus.MustNewConstSummary(c.desc, uint64(stats.NumGC), stats.PauseTotal.Seconds(), quantiles)
}
