package loadtest

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
)

// Metrics that the exchange exports and the report draws on.
const (
	tradesMetric  = "exchange_trades_total"
	latencyMetric = "exchange_matching_latency_nanoseconds"
	gcMetric      = "exchange_gc_pause_seconds"
)

// serverStats are the exchange's own counters, summed over symbols.
type serverStats struct {
	trades   int64
	requests int64             // Requests that matchers processed
	within   map[float64]int64 // Of those, how many took at most this many nanoseconds

	gcCount int64
	gcTotal time.Duration
	gcMax   time.Duration // Over the runtime's recent history, not since the start
}

func (s *serverStats) addBucket(bound float64, count int64) {
	if s.within == nil {
		s.within = make(map[float64]int64)
	}
	if !math.IsInf(bound, 1) {
		s.within[bound] += count
	}
}

// parseStats reads the Prometheus text format, as far as the exchange uses it.
func parseStats(r io.Reader) (*serverStats, error) {
	s := &serverStats{}
	found := make(map[string]bool)
	for sc := bufio.NewScanner(r); ; {
		if !sc.Scan() {
			if err := sc.Err(); err != nil {
				return nil, err
			}
			break
		}
		series, text, ok := cutLast(sc.Text(), " ")
		if !ok || strings.HasPrefix(series, "#") {
			continue
		}
		name, labels, _ := strings.Cut(series, "{")
		if !strings.HasPrefix(name, tradesMetric) && !strings.HasPrefix(name, latencyMetric) && !strings.HasPrefix(name, gcMetric) {
			continue
		}
		v, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return nil, fmt.Errorf("metric %s: %w", series, err)
		}
		found[name] = true
		switch name {
		case tradesMetric:
			s.trades += int64(v)
		case latencyMetric + "_count":
			s.requests += int64(v)
		case latencyMetric + "_bucket":
			bound, err := strconv.ParseFloat(label(labels, "le"), 64)
			if err != nil {
				return nil, fmt.Errorf("metric %s: %w", series, err)
			}
			s.addBucket(bound, int64(v))
		case gcMetric + "_count":
			s.gcCount = int64(v)
		case gcMetric + "_sum":
			s.gcTotal = seconds(v)
		case gcMetric:
			if label(labels, "quantile") == "1" {
				s.gcMax = seconds(v)
			}
		}
	}
	for _, name := range []string{tradesMetric, latencyMetric + "_count", gcMetric + "_count"} {
		if !found[name] {
			return nil, fmt.Errorf("no %s metric; is this the exchange's metrics URL?", name)
		}
	}
	return s, nil
}

func cutLast(s, sep string) (before, after string, found bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+len(sep):], true
}

// label extracts a value from `a="x",b="y"}`. The exchange's values never need escaping.
func label(labels, name string) string {
	for _, pair := range strings.Split(strings.TrimSuffix(labels, "}"), ",") {
		if k, v, _ := strings.Cut(pair, "="); k == name {
			return strings.Trim(v, `"`)
		}
	}
	return ""
}

func seconds(v float64) time.Duration { return time.Duration(math.Round(v * float64(time.Second))) }
