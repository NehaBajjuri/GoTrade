// Package matching implements a price-time-priority matching engine for a
// single symbol. Each symbol has its own engine and lock, so different symbols
// match fully in parallel.
package matching

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
)

type MatchingEngine struct {
	OrderBook *orderbook.OrderBook
	mu        sync.Mutex

	nextTradeID func() string
	now         func() time.Time
}

// NewMatchingEngine creates an engine with a local trade ID sequence.
func NewMatchingEngine(book *orderbook.OrderBook) *MatchingEngine {
	var n atomic.Uint64
	return NewMatchingEngineWithIDs(book, func() string {
		return fmt.Sprintf("TRADE-%d", n.Add(1))
	})
}

// NewMatchingEngineWithIDs creates an engine using a shared trade ID generator.
func NewMatchingEngineWithIDs(book *orderbook.OrderBook, nextTradeID func() string) *MatchingEngine {
	return &MatchingEngine{OrderBook: book, nextTradeID: nextTradeID, now: time.Now}
}

// SubmitOrder matches an incoming order against the opposite side of the book.
//
// Limit orders trade at prices at or better than their limit; any remainder
// rests on the book. Market orders sweep the book and any unfilled remainder
// is cancelled (immediate-or-cancel). Trades print at the resting order's
// price. The incoming order's status, filled quantity and average price are
// updated in place, as are those of every resting order it trades against.
func (me *MatchingEngine) SubmitOrder(order *models.Order) []*models.Trade {
	me.mu.Lock()
	defer me.mu.Unlock()

	now := me.now()
	if order.CreatedAt.IsZero() {
		order.CreatedAt = now
	}
	order.UpdatedAt = now
	if order.Status == "" {
		order.Status = models.New
	}

	trades := make([]*models.Trade, 0, 1)
	contra := order.Side.Opposite()

	me.OrderBook.Update(func() {
		for order.RemainingQty() > 0 {
			best := me.OrderBook.PeekLocked(contra)
			if best == nil || (order.Type == models.Limit && !crosses(order, best)) {
				break
			}
			qty := min(order.RemainingQty(), best.RemainingQty())
			price := best.Price

			order.Fill(qty, price, now)
			best.Fill(qty, price, now)
			trades = append(trades, me.newTrade(order, best, qty, price, now))

			if best.RemainingQty() == 0 {
				me.OrderBook.PopLocked(contra)
			}
		}

		if order.RemainingQty() > 0 {
			if order.Type == models.Limit {
				me.OrderBook.InsertLocked(order)
			} else {
				order.Status = models.Cancelled
				order.UpdatedAt = now
			}
		}
	})
	return trades
}

// RestoreOrder rests a previously accepted order without matching it. It is
// used to rebuild the book from persistent storage on startup.
func (me *MatchingEngine) RestoreOrder(order *models.Order) {
	me.mu.Lock()
	defer me.mu.Unlock()
	me.OrderBook.AddOrder(order)
}

// CancelOrder removes a resting order and marks it cancelled. It returns the
// order and true if it was found on the book.
func (me *MatchingEngine) CancelOrder(orderID string) (*models.Order, bool) {
	me.mu.Lock()
	defer me.mu.Unlock()
	var o *models.Order
	me.OrderBook.Update(func() {
		o = me.OrderBook.RemoveLocked(orderID)
		if o != nil {
			o.Status = models.Cancelled
			o.UpdatedAt = me.now()
		}
	})
	return o, o != nil
}

func crosses(taker, maker *models.Order) bool {
	if taker.Side == models.Buy {
		return taker.Price >= maker.Price
	}
	return taker.Price <= maker.Price
}

func (me *MatchingEngine) newTrade(taker, maker *models.Order, qty int64, price float64, at time.Time) *models.Trade {
	t := &models.Trade{
		ID:        me.nextTradeID(),
		Symbol:    taker.Symbol,
		Price:     price,
		Quantity:  qty,
		TakerSide: taker.Side,
		Timestamp: at,
	}
	buy, sell := taker, maker
	if taker.Side == models.Sell {
		buy, sell = maker, taker
	}
	t.BuyOrderID, t.BuyAccountID = buy.ID, buy.AccountID
	t.SellOrderID, t.SellAccountID = sell.ID, sell.AccountID
	return t
}
