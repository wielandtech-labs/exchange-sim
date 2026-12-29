// Package feed fans market data out from the matching engine to subscribers.
package feed

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/wielandtech-labs/exchange-sim/engine"
)

// RecentTradeCount is how many trades are kept per symbol for RecentTrades.
const RecentTradeCount = 100

// Errors returned by the hub. Compare with errors.Is.
var (
	ErrUnknownChannel = errors.New("unknown channel")
	ErrClosed         = errors.New("market data feed closed")
)

// Subscriber receives encoded market data messages. Implementations must be
// usable as map keys; in practice, pointers.
type Subscriber interface {
	// Send queues a message without blocking, as one stalled subscriber would
	// otherwise hold up the feed and then matching itself. Returning false means
	// the subscriber cannot keep up or is gone, and unsubscribes it from
	// everything. The message is shared and must not be modified.
	Send(msg []byte) bool
}

// Hub distributes trades and book updates to subscribers of the channels
// "trades.<symbol>" and "book.<symbol>". A single goroutine, Run, owns the
// subscriptions and the book copies. All other methods are safe for concurrent use.
type Hub struct {
	symbols  map[string]*symbolFeed // Fixed at construction, so read without locking
	commands chan command
	done     chan struct{} // Closed when Run returns
	log      *slog.Logger
}

type subscribers map[Subscriber]struct{}

type symbolFeed struct {
	symbol string
	recent tradeLog

	// Owned by Run.
	book      bookView
	bookSubs  subscribers
	tradeSubs subscribers
}

type command struct {
	action action
	sub    Subscriber
	topics []topic
}

type action uint8

const (
	subscribe action = iota
	unsubscribe
	remove
)

type topic struct {
	feed *symbolFeed
	book bool // Otherwise trades
}

// NewHub creates a hub for the given symbols. Call Run to begin publishing. A nil
// log selects slog.Default().
func NewHub(symbols []string, log *slog.Logger) *Hub {
	if log == nil {
		log = slog.Default()
	}
	h := &Hub{
		symbols:  make(map[string]*symbolFeed, len(symbols)),
		commands: make(chan command),
		done:     make(chan struct{}),
		log:      log,
	}
	for _, s := range symbols {
		h.symbols[s] = &symbolFeed{symbol: s, bookSubs: subscribers{}, tradeSubs: subscribers{}}
	}
	return h
}

// Run publishes both streams until they are closed. It never waits for a
// subscriber, so it is fit to drain an exchange that uses engine.OverflowBlock.
// It must be called exactly once.
func (h *Hub) Run(trades <-chan engine.Trade, updates <-chan engine.L2Update) {
	defer close(h.done)
	h.log.Debug("market data feed started", "symbols", len(h.symbols))
	defer h.log.Debug("market data feed stopped")
	for trades != nil || updates != nil {
		select {
		case t, ok := <-trades:
			if !ok {
				trades = nil
				continue
			}
			h.publishTrade(t)
		case u, ok := <-updates:
			if !ok {
				updates = nil
				continue
			}
			h.publishUpdate(u)
		case c := <-h.commands:
			h.execute(c)
		}
	}
}

// Subscribe adds sub to channels. Each newly subscribed book channel starts with
// a snapshot of the full book, followed by every later update. If any channel is
// unknown, none are subscribed.
func (h *Hub) Subscribe(sub Subscriber, channels []string) error {
	err := h.request(subscribe, sub, channels)
	if err == nil {
		h.log.Debug("subscribed", "channels", channels)
	}
	return err
}

// Unsubscribe removes sub from channels, ignoring any it is not subscribed to.
// Messages that are already queued may still arrive afterwards.
func (h *Hub) Unsubscribe(sub Subscriber, channels []string) error {
	err := h.request(unsubscribe, sub, channels)
	if err == nil {
		h.log.Debug("unsubscribed", "channels", channels)
	}
	return err
}

// Remove unsubscribes sub from everything.
func (h *Hub) Remove(sub Subscriber) {
	_ = h.do(command{action: remove, sub: sub}) // A closed hub holds no work to undo.
}

// RecentTrades returns up to RecentTradeCount trades, newest first. It reports
// false if the symbol is unknown.
func (h *Hub) RecentTrades(symbol string) ([]engine.Trade, bool) {
	f, ok := h.symbols[symbol]
	if !ok {
		return nil, false
	}
	return f.recent.newestFirst(), true
}

func (h *Hub) request(a action, sub Subscriber, channels []string) error {
	topics := make([]topic, 0, len(channels))
	for _, name := range channels {
		kind, symbol, _ := strings.Cut(name, ".")
		f, ok := h.symbols[symbol]
		if !ok || (kind != "book" && kind != "trades") {
			return fmt.Errorf("%w: %q", ErrUnknownChannel, name)
		}
		topics = append(topics, topic{feed: f, book: kind == "book"})
	}
	return h.do(command{action: a, sub: sub, topics: topics})
}

func (h *Hub) do(c command) error {
	select {
	case h.commands <- c:
		return nil
	case <-h.done:
		return ErrClosed
	}
}

func (t topic) subscribers() subscribers {
	if t.book {
		return t.feed.bookSubs
	}
	return t.feed.tradeSubs
}

func (h *Hub) execute(c command) {
	switch c.action {
	case subscribe:
		for _, t := range c.topics {
			subs := t.subscribers()
			if _, already := subs[c.sub]; already {
				continue
			}
			if t.book && !c.sub.Send(encodeSnapshot(t.feed.book.snapshot(t.feed.symbol))) {
				h.drop(c.sub)
				return
			}
			subs[c.sub] = struct{}{}
		}
	case unsubscribe:
		for _, t := range c.topics {
			delete(t.subscribers(), c.sub)
		}
	case remove:
		h.drop(c.sub)
	}
}

func (h *Hub) drop(sub Subscriber) {
	for _, f := range h.symbols {
		delete(f.bookSubs, sub)
		delete(f.tradeSubs, sub)
	}
}

func (h *Hub) publishTrade(t engine.Trade) {
	f, ok := h.symbols[t.Symbol]
	if !ok {
		return
	}
	f.recent.add(t)
	if len(f.tradeSubs) > 0 {
		h.broadcast(f.tradeSubs, encodeTrade(t))
	}
}

func (h *Hub) publishUpdate(u engine.L2Update) {
	f, ok := h.symbols[u.Symbol]
	if !ok {
		return
	}
	f.book.apply(u)
	if len(f.bookSubs) > 0 {
		h.broadcast(f.bookSubs, encodeUpdate(u))
	}
}

func (h *Hub) broadcast(subs subscribers, msg []byte) {
	for sub := range subs {
		if !sub.Send(msg) {
			h.log.Debug("dropping subscriber that is slow or gone")
			h.drop(sub)
		}
	}
}

// tradeLog is a ring of the latest trades. It has its own lock because REST
// handlers read it while Run writes; neither holds it for long.
type tradeLog struct {
	mu     sync.Mutex
	trades [RecentTradeCount]engine.Trade
	total  int // Trades ever added
}

func (l *tradeLog) add(t engine.Trade) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.trades[l.total%RecentTradeCount] = t
	l.total++
}

func (l *tradeLog) newestFirst() []engine.Trade {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]engine.Trade, min(l.total, RecentTradeCount))
	for i := range out {
		out[i] = l.trades[(l.total-1-i)%RecentTradeCount]
	}
	return out
}

type snapshotMessage struct {
	Type      string  `json:"type"`
	Symbol    string  `json:"symbol"`
	Bids      []Level `json:"bids"`
	Asks      []Level `json:"asks"`
	Timestamp string  `json:"timestamp"`
}

type updateMessage struct {
	Type      string `json:"type"`
	Symbol    string `json:"symbol"`
	Side      string `json:"side"` // "bid" or "ask"
	Price     string `json:"price"`
	Qty       int64  `json:"qty"` // New total at this price; 0 removes the level
	Timestamp string `json:"timestamp"`
}

type tradeMessage struct {
	Type      string `json:"type"`
	Symbol    string `json:"symbol"`
	Price     string `json:"price"`
	Qty       int64  `json:"qty"`
	Aggressor string `json:"aggressor"`
	Timestamp string `json:"timestamp"`
}

func encodeSnapshot(s engine.BookSnapshot) []byte {
	return encode(snapshotMessage{
		Type:      "book_snapshot",
		Symbol:    s.Symbol,
		Bids:      Levels(s.Bids),
		Asks:      Levels(s.Asks),
		Timestamp: FormatTime(s.Timestamp),
	})
}

func encodeUpdate(u engine.L2Update) []byte {
	side := "bid"
	if u.Side == engine.Sell {
		side = "ask"
	}
	return encode(updateMessage{
		Type:      "book_update",
		Symbol:    u.Symbol,
		Side:      side,
		Price:     engine.FormatPrice(u.Price),
		Qty:       u.Qty,
		Timestamp: FormatTime(u.Timestamp),
	})
}

func encodeTrade(t engine.Trade) []byte {
	return encode(tradeMessage{
		Type:      "trade",
		Symbol:    t.Symbol,
		Price:     engine.FormatPrice(t.Price),
		Qty:       t.Qty,
		Aggressor: t.AggressorSide.String(),
		Timestamp: FormatTime(t.Timestamp),
	})
}

// encode panics on failure, which is impossible for the plain structs above.
func encode(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
