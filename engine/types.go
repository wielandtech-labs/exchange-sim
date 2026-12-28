// Package engine implements a price-time priority limit order book and the
// per-symbol matching goroutines that drive it.
package engine

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

// Errors returned by the engine. Compare with errors.Is.
var (
	ErrInvalidOrder          = errors.New("invalid order")
	ErrDuplicateOrder        = errors.New("duplicate order ID")
	ErrOrderNotFound         = errors.New("order not found")
	ErrNoLiquidity           = errors.New("no liquidity for market order")
	ErrInsufficientLiquidity = errors.New("insufficient liquidity to fill order in full")
	ErrInvalidRequest        = errors.New("invalid request")
	ErrBackpressure          = errors.New("matcher inbox full")
	ErrUnknownSymbol         = errors.New("unknown symbol")
	ErrNotStarted            = errors.New("exchange not started")
	ErrStopped               = errors.New("matcher stopped")
)

// MaxOrderQty is the largest accepted order quantity. It leaves room for
// millions of maximum-size orders at one price before a level's int64 total
// could overflow.
const MaxOrderQty int64 = 1_000_000_000_000

// Side is the side of the book an order belongs to.
type Side uint8

// Order sides.
const (
	Buy  Side = 1
	Sell Side = 2
)

func (s Side) String() string {
	switch s {
	case Buy:
		return "buy"
	case Sell:
		return "sell"
	default:
		return "unknown"
	}
}

// OrderType determines how an order matches and what happens to any remainder.
type OrderType uint8

// Order types.
const (
	Limit  OrderType = 1
	Market OrderType = 2
	IOC    OrderType = 3 // Immediate or Cancel
	FOK    OrderType = 4 // Fill or Kill
)

func (t OrderType) String() string {
	switch t {
	case Limit:
		return "limit"
	case Market:
		return "market"
	case IOC:
		return "ioc"
	case FOK:
		return "fok"
	default:
		return "unknown"
	}
}

// OrderStatus is the lifecycle state of an order.
type OrderStatus uint8

// Order statuses.
const (
	New             OrderStatus = 1
	PartiallyFilled OrderStatus = 2
	Filled          OrderStatus = 3
	Canceled        OrderStatus = 4
	Rejected        OrderStatus = 5
)

func (s OrderStatus) String() string {
	switch s {
	case New:
		return "new"
	case PartiallyFilled:
		return "partially_filled"
	case Filled:
		return "filled"
	case Canceled:
		return "canceled"
	case Rejected:
		return "rejected"
	default:
		return "unknown"
	}
}

// Order represents a single order in the book.
// Allocated from sync.Pool to reduce GC pressure; see OrderBook.AcquireOrder.
type Order struct {
	ID        uint64
	Symbol    string
	Side      Side
	Type      OrderType
	Price     int64 // Hundredths of a cent (4 decimal places): $150.25 = 1502500
	Qty       int64 // Remaining quantity
	OrigQty   int64 // Original quantity, set by the book on receipt
	Status    OrderStatus
	Timestamp int64 // UnixNano at receipt

	// Sum of price*qty over all fills, as a 128-bit value because the product
	// of a valid price and quantity can exceed 64 bits.
	notionalHi, notionalLo uint64

	// Intrusive FIFO queue links, plus the owning level for O(1) unlinking.
	prev  *Order
	next  *Order
	level *PriceLevel
}

func (o *Order) filledQty() int64 { return o.OrigQty - o.Qty }

// applyFill records an execution of qty at price and advances the status.
func (o *Order) applyFill(price, qty int64) {
	hi, lo := bits.Mul64(uint64(price), uint64(qty))
	var carry uint64
	o.notionalLo, carry = bits.Add64(o.notionalLo, lo, 0)
	o.notionalHi, _ = bits.Add64(o.notionalHi, hi, carry)

	o.Qty -= qty
	if o.Qty == 0 {
		o.Status = Filled
	} else {
		o.Status = PartiallyFilled
	}
}

// avgFillPx returns the volume-weighted average fill price, rounded half up.
func (o *Order) avgFillPx() int64 {
	filled := uint64(o.filledQty())
	if filled == 0 {
		return 0
	}
	lo, carry := bits.Add64(o.notionalLo, filled/2, 0)
	// The quotient is an average of int64 prices, so it always fits.
	avg, _ := bits.Div64(o.notionalHi+carry, lo, filled)
	return int64(avg)
}

// Trade represents a matched trade between two orders.
type Trade struct {
	ID            uint64 // Unique and increasing within a symbol
	Symbol        string
	Price         int64
	Qty           int64
	BuyOrderID    uint64
	SellOrderID   uint64
	AggressorSide Side // Which side initiated the trade
	Timestamp     int64
}

// PriceLevel holds all orders at a single price, in FIFO order.
type PriceLevel struct {
	Price    int64
	TotalQty int64 // Sum of all remaining order quantities at this level
	Count    int32 // Number of orders

	head *Order
	tail *Order
}

// push appends an order to the back of the queue.
func (l *PriceLevel) push(o *Order) {
	o.level = l
	o.prev = l.tail
	if l.tail != nil {
		l.tail.next = o
	} else {
		l.head = o
	}
	l.tail = o
	l.TotalQty += o.Qty
	l.Count++
}

// unlink removes an order, along with its remaining quantity, from the queue.
func (l *PriceLevel) unlink(o *Order) {
	if o.prev != nil {
		o.prev.next = o.next
	} else {
		l.head = o.next
	}
	if o.next != nil {
		o.next.prev = o.prev
	} else {
		l.tail = o.prev
	}
	o.prev, o.next, o.level = nil, nil, nil
	l.TotalQty -= o.Qty
	l.Count--
}

// ExecutionReport is emitted for every order state change.
type ExecutionReport struct {
	OrderID   uint64
	Symbol    string
	Side      Side
	Type      OrderType
	Status    OrderStatus
	Price     int64
	Qty       int64 // Remaining; on Canceled and Rejected, the quantity that never filled
	FilledQty int64 // Cumulative filled
	AvgFillPx int64 // Volume-weighted average fill price
	Timestamp int64
	TradeID   uint64 // Non-zero if this report is from a fill
}

// L2Update represents a change to a price level in the book.
type L2Update struct {
	Symbol    string
	Side      Side
	Price     int64
	Qty       int64 // New total qty at this level (0 = level removed)
	Count     int32 // New number of orders at this level
	Timestamp int64
}

// BookSnapshot is a point-in-time view of the order book.
type BookSnapshot struct {
	Symbol    string
	Bids      []L2Entry // Sorted best (highest) first
	Asks      []L2Entry // Sorted best (lowest) first
	Timestamp int64
}

// L2Entry is one aggregated price level in a BookSnapshot.
type L2Entry struct {
	Price int64
	Qty   int64
	Count int32
}

// priceScale is the number of fixed-point units in 1.
const priceScale = 10000

// PriceFromFloat converts a decimal price to fixed point.
func PriceFromFloat(f float64) int64 { return int64(math.Round(f * 10000)) }

// PriceToFloat converts a fixed-point price to a float, for display only.
func PriceToFloat(p int64) float64 { return float64(p) / 10000 }

// FormatPrice renders a fixed-point price with 4 decimal places. It is exact for
// every int64, unlike a conversion through float64.
func FormatPrice(p int64) string {
	sign, u := "", uint64(p)
	if p < 0 {
		sign, u = "-", -u
	}
	frac := strconv.FormatUint(u%priceScale, 10)
	return sign + strconv.FormatUint(u/priceScale, 10) + "." + "0000"[len(frac):] + frac
}

// ParsePrice converts a non-negative decimal string such as "150.25" to fixed
// point without rounding. More than 4 decimal places is an error.
func ParsePrice(s string) (int64, error) {
	whole, frac, hasPoint := strings.Cut(s, ".")
	if hasPoint && (frac == "" || len(frac) > 4) {
		return 0, fmt.Errorf("%w: price %q must have 1 to 4 digits after the decimal point", ErrInvalidOrder, s)
	}
	digits := whole + frac + "0000"[len(frac):]
	// ParseUint rejects signs; the bit size keeps the result within int64.
	p, err := strconv.ParseUint(digits, 10, 63)
	if err != nil || whole == "" {
		return 0, fmt.Errorf("%w: price %q is not a valid decimal number", ErrInvalidOrder, s)
	}
	return int64(p), nil
}

// validateOrder checks the order fields that do not depend on book state.
func validateOrder(side Side, typ OrderType, price, qty int64) error {
	if side != Buy && side != Sell {
		return fmt.Errorf("%w: unknown side %d", ErrInvalidOrder, side)
	}
	switch typ {
	case Limit, IOC, FOK:
		if price <= 0 {
			return fmt.Errorf("%w: positive price required for %s orders", ErrInvalidOrder, typ)
		}
	case Market:
	default:
		return fmt.Errorf("%w: unknown order type %d", ErrInvalidOrder, typ)
	}
	if qty <= 0 || qty > MaxOrderQty {
		return fmt.Errorf("%w: quantity must be between 1 and %d", ErrInvalidOrder, MaxOrderQty)
	}
	return nil
}
