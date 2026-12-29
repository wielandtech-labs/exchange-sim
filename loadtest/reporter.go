package loadtest

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

const (
	maxLatency         = time.Minute
	significantFigures = 3
)

func newHistogram() *hdrhistogram.Histogram {
	return hdrhistogram.New(1, int64(maxLatency), significantFigures)
}

// recorder collects latencies in HDR histograms. It is not safe for concurrent use.
//
// A worker that waits for a slow answer does not send the requests that were due
// meanwhile, so the slow period is sampled less than it should be. This
// coordinated omission hides exactly the tail that matters. The corrected
// histogram makes up for it: an answer that took longer than the interval at
// which the worker should have been sending also counts as the latencies that the
// missing requests would have seen.
type recorder struct {
	interval  time.Duration // Expected time between requests; 0 disables correction
	corrected *hdrhistogram.Histogram
	raw       *hdrhistogram.Histogram
	counts    [requestKinds][results]int64
}

func newRecorder(interval time.Duration) *recorder {
	return &recorder{interval: interval, corrected: newHistogram(), raw: newHistogram()}
}

func (r *recorder) record(kind requestKind, res result, latency time.Duration) error {
	r.counts[kind][res]++
	if err := r.raw.RecordValue(int64(latency)); err != nil {
		return err
	}
	return r.corrected.RecordCorrectedValue(int64(latency), int64(r.interval))
}

func (r *recorder) merge(from *recorder) {
	r.corrected.Merge(from.corrected)
	r.raw.Merge(from.raw)
	for k := range r.counts {
		for res := range r.counts[k] {
			r.counts[k][res] += from.counts[k][res]
		}
	}
}

// Report is the result of a run. All durations in its JSON form are nanoseconds.
type Report struct {
	Target     string        `json:"target"`
	Symbols    []string      `json:"symbols"`
	Workers    int           `json:"workers"`
	TargetRate float64       `json:"target_orders_per_second"` // 0 if unlimited
	Duration   time.Duration `json:"duration_ns"`

	// Orders counts every request, cancels included.
	Orders          int64   `json:"orders"`
	OrdersPerSecond float64 `json:"orders_per_second"`
	Limits          int64   `json:"limit_orders"`
	Markets         int64   `json:"market_orders"`
	Cancels         int64   `json:"cancels"`
	Rejected        int64   `json:"rejected"`
	CancelsTooLate  int64   `json:"cancels_too_late"` // The order had just been filled

	// Latency runs from just before a request is serialized to the receipt of the
	// first response to it. It is corrected for coordinated omission if the run
	// had a target rate; Uncorrected is what the workers saw themselves.
	Latency     Percentiles `json:"latency"`
	Uncorrected Percentiles `json:"uncorrected_latency"`

	// Exchange is nil if its metrics were not available.
	Exchange *ExchangeReport `json:"exchange,omitempty"`
	System   System          `json:"system"`
}

// Percentiles summarizes a latency distribution.
type Percentiles struct {
	P50  time.Duration `json:"p50_ns"`
	P95  time.Duration `json:"p95_ns"`
	P99  time.Duration `json:"p99_ns"`
	P999 time.Duration `json:"p999_ns"`
	Max  time.Duration `json:"max_ns"`
}

// ExchangeReport is what the exchange measured about itself during the run.
type ExchangeReport struct {
	Trades int64 `json:"trades"`

	// Matching is the distribution of the time spent on the matching goroutine,
	// which excludes waiting in the inbox.
	Matching []Bucket `json:"matching_latency"`

	GCPauses   int64         `json:"gc_pauses"`
	GCTotal    time.Duration `json:"gc_total_ns"`
	GCMaxPause time.Duration `json:"gc_max_pause_ns"`
}

// Bucket says which share of requests took at most Within.
type Bucket struct {
	Within time.Duration `json:"within_ns"`
	Share  float64       `json:"share"`
}

// System describes the machine that the load generator runs on.
type System struct {
	Cores  int    `json:"cores"`
	CPU    string `json:"cpu"`
	Memory int64  `json:"memory_bytes"` // 0 if unknown
	OS     string `json:"os"`
	Go     string `json:"go"`
}

func newReport(cfg GeneratorConfig, target string, elapsed time.Duration, rec *recorder, before, after *serverStats, maxPause time.Duration) *Report {
	kind := func(k requestKind) (n int64) {
		for _, c := range rec.counts[k] {
			n += c
		}
		return n
	}
	r := &Report{
		Target: target, Symbols: cfg.Symbols, Workers: cfg.Workers, TargetRate: cfg.OrdersPerSecond, Duration: elapsed,
		Limits: kind(limitOrder), Markets: kind(marketOrder), Cancels: kind(cancelOrder),
		Rejected:       rec.counts[limitOrder][rejected] + rec.counts[marketOrder][rejected],
		CancelsTooLate: rec.counts[cancelOrder][tooLate],
		Latency:        percentiles(rec.corrected),
		Uncorrected:    percentiles(rec.raw),
		System:         thisSystem(),
	}
	r.Orders = r.Limits + r.Markets + r.Cancels
	r.OrdersPerSecond = float64(r.Orders) / elapsed.Seconds()
	if before != nil && after != nil {
		r.Exchange = newExchangeReport(before, after, maxPause)
	}
	return r
}

func newExchangeReport(before, after *serverStats, maxPause time.Duration) *ExchangeReport {
	e := &ExchangeReport{
		Trades:   after.trades - before.trades,
		GCPauses: after.gcCount - before.gcCount,
		GCTotal:  after.gcTotal - before.gcTotal,
	}
	if e.GCPauses > 0 {
		e.GCMaxPause = max(maxPause, after.gcMax)
	}
	if n := after.requests - before.requests; n > 0 {
		for bound, count := range after.within {
			e.Matching = append(e.Matching, Bucket{time.Duration(bound), float64(count-before.within[bound]) / float64(n)})
		}
		slices.SortFunc(e.Matching, func(a, b Bucket) int { return int(a.Within - b.Within) })
	}
	return e
}

func percentiles(h *hdrhistogram.Histogram) Percentiles {
	at := func(p float64) time.Duration { return time.Duration(h.ValueAtPercentile(p)) }
	return Percentiles{P50: at(50), P95: at(95), P99: at(99), P999: at(99.9), Max: time.Duration(h.Max())}
}

// WriteJSON writes the report as indented JSON.
func (r *Report) WriteJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

// WriteText writes the report for people to read.
func (r *Report) WriteText(w io.Writer) error {
	var b strings.Builder
	p := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	table := func(title string, l Percentiles) {
		p("\n%s:", title)
		p("  p50:  %s", micros(l.P50))
		p("  p95:  %s", micros(l.P95))
		p("  p99:  %s", micros(l.P99))
		p("  p999: %s", micros(l.P999))
		p("  max:  %s", micros(l.Max))
	}

	p("=== Exchange-Sim Benchmark Report ===")
	p("Target:           %s, %d symbols, %d workers", r.Target, len(r.Symbols), r.Workers)
	p("Duration:         %.2fs", r.Duration.Seconds())
	p("Orders submitted: %s (%s limit, %s market, %s cancel)", commas(r.Orders), commas(r.Limits), commas(r.Markets), commas(r.Cancels))
	rate := "unlimited"
	if r.TargetRate > 0 {
		rate = commas(int64(math.Round(r.TargetRate)))
	}
	p("Orders/sec:       %s (target: %s)", commas(int64(math.Round(r.OrdersPerSecond))), rate)
	if r.Exchange != nil {
		p("Trades executed:  %s", commas(r.Exchange.Trades))
	}
	p("Rejected:         %s, plus %s cancels that came too late", commas(r.Rejected), commas(r.CancelsTooLate))

	if r.TargetRate > 0 {
		table("Matching Latency (end-to-end, corrected for coordinated omission)", r.Latency)
		table("Uncorrected", r.Uncorrected)
	} else {
		table("Matching Latency (end-to-end, not corrected for coordinated omission)", r.Uncorrected)
	}

	if e := r.Exchange; e != nil {
		p("\nTime on the matching goroutine (excludes queueing):")
		for _, m := range e.Matching {
			p("  within %s %8.4f%%", micros(m.Within), 100*m.Share)
		}
		p("\nGC Impact:")
		p("  Pauses:    %s", commas(e.GCPauses))
		p("  Total:     %s", millis(e.GCTotal))
		p("  Max pause: %s", millis(e.GCMaxPause))
	}

	p("\nSystem:")
	p("  CPU:    %d cores (%s)", r.System.Cores, r.System.CPU)
	if r.System.Memory > 0 {
		p("  Memory: %.0f GB", float64(r.System.Memory)/(1<<30))
	}
	p("  OS:     %s", r.System.OS)
	p("  Go:     %s", r.System.Go)
	_, err := io.WriteString(w, b.String())
	return err
}

func micros(d time.Duration) string { return fmt.Sprintf("%8.1f us", float64(d)/1e3) }
func millis(d time.Duration) string { return fmt.Sprintf("%.2f ms", float64(d)/1e6) }

// commas formats a non-negative number with thousands separators.
func commas(n int64) string {
	s := strconv.FormatInt(n, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// thisSystem describes this machine. Details come from /proc, so only Linux has all of them.
func thisSystem() System {
	s := System{
		Cores: runtime.GOMAXPROCS(0),
		CPU:   procField("/proc/cpuinfo", "model name"),
		OS:    runtime.GOOS,
		Go:    strings.TrimPrefix(runtime.Version(), "go"),
	}
	if s.CPU == "" {
		s.CPU = runtime.GOARCH
	}
	if kb, ok := strings.CutSuffix(procField("/proc/meminfo", "MemTotal"), " kB"); ok {
		n, _ := strconv.ParseInt(kb, 10, 64) // 0, meaning unknown, on failure
		s.Memory = n << 10
	}
	if release, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		s.OS = "Linux " + strings.TrimSpace(string(release))
	}
	return s
}

// procField returns the first value of a "key : value" line, or "" if there is none.
func procField(path, key string) string {
	data, _ := os.ReadFile(path)
	for _, line := range strings.Split(string(data), "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(k) == key {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
