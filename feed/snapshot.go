package feed

import (
	"time"

	"github.com/tidwall/btree"

	"github.com/wielandtech-labs/exchange-sim/engine"
)

// Level is the wire form of one aggregated price level.
type Level struct {
	Price string `json:"price"`
	Qty   int64  `json:"qty"`
	Count int32  `json:"count"`
}

// Levels converts engine levels to their wire form. It never returns nil, so an
// empty side encodes as [] rather than null.
func Levels(entries []engine.L2Entry) []Level {
	levels := make([]Level, len(entries))
	for i, e := range entries {
		levels[i] = Level{Price: engine.FormatPrice(e.Price), Qty: e.Qty, Count: e.Count}
	}
	return levels
}

// FormatTime renders a UnixNano timestamp as UTC with microseconds.
func FormatTime(ns int64) string { return string(AppendTime(nil, ns)) }

// AppendTime appends what FormatTime returns to b.
func AppendTime(b []byte, ns int64) []byte {
	return time.Unix(0, ns).UTC().AppendFormat(b, "2006-01-02T15:04:05.000000Z")
}

// bookView is a copy of one symbol's book, rebuilt from its L2 updates.
//
// Taking snapshots from this copy instead of asking the matcher means that a
// snapshot sits at an exact position in the update stream: a subscriber gets
// every later update and no earlier one, with nothing to reconcile.
type bookView struct {
	bids      btree.Map[int64, engine.L2Entry]
	asks      btree.Map[int64, engine.L2Entry]
	timestamp int64 // Of the last update; 0 before the first
}

func (v *bookView) apply(u engine.L2Update) {
	side := &v.bids
	if u.Side == engine.Sell {
		side = &v.asks
	}
	if u.Qty == 0 {
		side.Delete(u.Price)
	} else {
		side.Set(u.Price, engine.L2Entry{Price: u.Price, Qty: u.Qty, Count: u.Count})
	}
	v.timestamp = u.Timestamp
}

// snapshot returns every level, best first on both sides.
func (v *bookView) snapshot(symbol string) engine.BookSnapshot {
	s := engine.BookSnapshot{
		Symbol:    symbol,
		Bids:      make([]engine.L2Entry, 0, v.bids.Len()),
		Asks:      make([]engine.L2Entry, 0, v.asks.Len()),
		Timestamp: v.timestamp,
	}
	if s.Timestamp == 0 {
		s.Timestamp = time.Now().UnixNano()
	}
	v.bids.Reverse(func(_ int64, e engine.L2Entry) bool { s.Bids = append(s.Bids, e); return true })
	v.asks.Scan(func(_ int64, e engine.L2Entry) bool { s.Asks = append(s.Asks, e); return true })
	return s
}
