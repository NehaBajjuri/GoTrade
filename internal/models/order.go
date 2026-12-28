// Package models holds the core domain types shared by every layer of GoTrade.
package models

import (
	"math"
	"time"
	"unicode"
	"unicode/utf8"
)

type Side string

const (
	Buy  Side = "BUY"
	Sell Side = "SELL"
)

// Opposite returns the other side of the book.
func (s Side) Opposite() Side {
	if s == Buy {
		return Sell
	}
	return Buy
}

func (s Side) Valid() bool { return s == Buy || s == Sell }

type OrderType string

const (
	Market OrderType = "MARKET"
	Limit  OrderType = "LIMIT"
)

func (t OrderType) Valid() bool { return t == Market || t == Limit }

type OrderStatus string

const (
	New             OrderStatus = "NEW"
	PartiallyFilled OrderStatus = "PARTIALLY_FILLED"
	Filled          OrderStatus = "FILLED"
	Cancelled       OrderStatus = "CANCELLED"
	Rejected        OrderStatus = "REJECTED"
)

// Terminal reports whether no further state transitions are possible.
func (s OrderStatus) Terminal() bool {
	return s == Filled || s == Cancelled || s == Rejected
}

// Order is a single order and its full lifecycle state.
//
// Lifecycle: NEW -> PARTIALLY_FILLED -> FILLED, with CANCELLED reachable from
// any non-terminal state and REJECTED only at entry (pre-trade risk).
type Order struct {
	ID            string      `json:"id"`
	ClientOrderID string      `json:"client_order_id,omitempty"`
	AccountID     string      `json:"account_id"`
	Symbol        string      `json:"symbol"`
	Side          Side        `json:"side"`
	Type          OrderType   `json:"type"`
	Price         float64     `json:"price"`
	Quantity      int64       `json:"quantity"`
	FilledQty     int64       `json:"filled_quantity"`
	AvgFillPrice  float64     `json:"avg_fill_price"`
	Status        OrderStatus `json:"status"`
	RejectReason  string      `json:"reject_reason,omitempty"`
	Seq           uint64      `json:"seq"`
	CreatedAt     time.Time   `json:"created_at"`
	UpdatedAt     time.Time   `json:"updated_at"`
}

func (o *Order) IsFullyFilled() bool {
	return o.FilledQty == o.Quantity
}

func (o *Order) RemainingQty() int64 {
	return o.Quantity - o.FilledQty
}

// Active reports whether the order can still trade.
func (o *Order) Active() bool {
	return o.Status == New || o.Status == PartiallyFilled || o.Status == ""
}

// Fill applies an execution of qty at price and advances the order status.
func (o *Order) Fill(qty int64, price float64, at time.Time) {
	notional := o.AvgFillPrice*float64(o.FilledQty) + price*float64(qty)
	o.FilledQty += qty
	o.AvgFillPrice = RoundAverage(notional / float64(o.FilledQty))
	if o.FilledQty >= o.Quantity {
		o.Status = Filled
	} else {
		o.Status = PartiallyFilled
	}
	o.UpdatedAt = at
}

// TickSize is the minimum price increment.
const TickSize = 0.01

const ticksPerUnit = 100 // 1 / TickSize

// RoundPrice snaps a price to the tick grid. Dividing by an exact integer
// (rather than multiplying by 0.01) yields the closest float64 to the decimal
// price, so 186.45 prints as 186.45, not 186.45000000000002.
func RoundPrice(p float64) float64 {
	return math.Round(p*ticksPerUnit) / ticksPerUnit
}

// RoundAverage trims floating-point noise from an average price. Averages fall
// between ticks, so snapping them to the tick grid after every fill would
// compound the error.
func RoundAverage(p float64) float64 {
	return math.Round(p*1e8) / 1e8
}

// MaxIDLen is the longest accepted account or client order ID, in characters.
const MaxIDLen = 64

// ValidID reports whether a client-supplied identifier is safe to store and
// log: at most MaxIDLen printable characters.
func ValidID(id string) bool {
	if !utf8.ValidString(id) || utf8.RuneCountInString(id) > MaxIDLen {
		return false
	}
	for _, r := range id {
		if !unicode.IsPrint(r) {
			return false
		}
	}
	return true
}
