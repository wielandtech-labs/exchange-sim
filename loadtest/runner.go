package loadtest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	answerTimeout = 10 * time.Second // Allowed for the last answers once the duration is over
	statsInterval = time.Second
)

// Target is an exchange under test.
type Target interface {
	// Name describes how requests reach the exchange.
	Name() string
	// connect opens a worker's session, which delivers reports to t.
	connect(ctx context.Context, worker int, t *tracker) (session, error)
	// stats reads the exchange's own counters. It returns nil if it has none.
	stats(ctx context.Context) (*serverStats, error)
}

// session is one worker's connection to the exchange.
type session interface {
	send(r request) error
	// failed is closed if the session breaks; err then says why.
	failed() <-chan struct{}
	err() error
	close()
}

// Run sends the configured order flow to the target and reports on it. It fails
// if any request goes unanswered or is refused for lack of capacity, because the
// latencies of the others would then be misleading.
func Run(ctx context.Context, cfg GeneratorConfig, target Target) (*Report, error) {
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	market := newMarket(len(cfg.Symbols), cfg.PriceModel)
	workers := make([]*worker, cfg.Workers)
	for i := range workers {
		t := newTracker()
		s, err := target.connect(ctx, i, t)
		if err != nil {
			return nil, fmt.Errorf("worker %d: %w", i, err)
		}
		defer s.close()
		workers[i] = &worker{
			gen: newGenerator(cfg, market, i), tracker: t, session: s,
			rec: newRecorder(cfg.expectedInterval()),
		}
	}
	before, err := target.stats(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading exchange metrics: %w", err)
	}

	start := time.Now()
	end := start.Add(cfg.Duration)
	timeout := time.AfterFunc(cfg.Duration+answerTimeout, func() {
		cancel(errors.New("timed out waiting for the exchange to answer"))
	})
	defer timeout.Stop()

	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	maxPause := make(chan time.Duration, 1)
	go func() { maxPause <- watchPauses(watchCtx, target) }()

	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.run(ctx, start, end); err != nil {
				cancel(err)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	stopWatch()
	pause := <-maxPause
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}

	total := newRecorder(cfg.expectedInterval())
	for _, w := range workers {
		total.merge(w.rec)
	}
	after, err := target.stats(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading exchange metrics: %w", err)
	}
	return newReport(cfg, target.Name(), elapsed, total, before, after, pause), nil
}

// watchPauses returns the longest GC pause seen until ctx ends. It polls because
// the runtime only remembers the most recent pauses.
func watchPauses(ctx context.Context, target Target) time.Duration {
	tick := time.NewTicker(statsInterval)
	defer tick.Stop()
	var longest time.Duration
	for {
		select {
		case <-ctx.Done():
			return longest
		case <-tick.C:
		}
		// A failed read is not fatal: the ones before and after the run are checked.
		if s, err := target.stats(ctx); err == nil && s != nil {
			longest = max(longest, s.gcMax)
		}
	}
}

type worker struct {
	gen     *generator
	tracker *tracker
	session session
	rec     *recorder
}

// run sends requests until end. A worker that has fallen behind its schedule
// sends immediately, so that the mean rate is kept if at all possible.
func (w *worker) run(ctx context.Context, start, end time.Time) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	<-timer.C

	due := start
	for {
		due = due.Add(w.gen.interarrival())
		if !due.Before(end) {
			return nil
		}
		if wait := time.Until(due); wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-w.session.failed():
				return w.session.err()
			case <-ctx.Done():
				return nil // Whoever canceled it has recorded the cause.
			}
		}

		req := w.gen.next(w.tracker)
		w.tracker.begin(req)
		sent := time.Now()
		if !sent.Before(end) {
			return nil
		}
		if err := w.session.send(req); err != nil {
			return err
		}
		select {
		case a := <-w.tracker.answers:
			if err := w.rec.record(req.kind, a.result, a.at.Sub(sent)); err != nil {
				return err
			}
		case <-w.session.failed():
			return w.session.err()
		case <-ctx.Done():
			return nil
		}
	}
}
