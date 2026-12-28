package engine

import "sync/atomic"

// OverflowPolicy selects what a producer does when an output channel is full
// because its consumer is too slow.
type OverflowPolicy uint8

const (
	// OverflowBlock waits for the consumer. No event is ever lost, and a stalled
	// consumer eventually surfaces to submitters as ErrBackpressure. The outputs
	// must be drained continuously, from a goroutine other than the submitter's.
	OverflowBlock OverflowPolicy = iota
	// OverflowDrop discards the event and counts it, so matching never waits.
	OverflowDrop
)

// emitter sends events to output channels under an OverflowPolicy.
type emitter struct {
	policy  OverflowPolicy
	abort   <-chan struct{} // Releases blocked sends; nil means never
	dropped atomic.Uint64
}

func emit[T any](e *emitter, ch chan<- T, v T) {
	select {
	case ch <- v:
		return
	default:
	}
	if e.policy == OverflowDrop {
		e.dropped.Add(1)
		return
	}
	select {
	case ch <- v:
	case <-e.abort:
		e.dropped.Add(1)
	}
}
