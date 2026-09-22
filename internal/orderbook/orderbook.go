// Package orderbook implements an in-memory limit order book with
// price-time priority. Bids are kept sorted best (highest) first and asks best
// (lowest) first; orders at the same price keep their arrival order.
package orderbook

import (
	"sort"
	"sync"

	"github.com/NehaBajjuri/gotrade/internal/models"
)

type OrderBook struct {
	mu         sync.RWMutex
	Symbol     string
	BuyOrders  []*models.Order
	SellOrders []*models.Order
}

func NewOrderBook() *OrderBook {
	return &OrderBook{
		BuyOrders:  make([]*models.Order, 0),
		SellOrders: make([]*models.Order, 0),
	}
}

// NewSymbolBook creates an empty book for a symbol.
func NewSymbolBook(symbol string) *OrderBook {
	ob := NewOrderBook()
	ob.Symbol = symbol
	return ob
}

// AddOrder rests an order on the book.
func (ob *OrderBook) AddOrder(order *models.Order) {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	ob.InsertLocked(order)
}

// Update runs fn while holding the book's write lock. The matching engine uses
// it so that order mutations are never observed half-done by readers.
func (ob *OrderBook) Update(fn func()) {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	fn()
}

// InsertLocked inserts an order behind all existing orders at the same price
// (time priority). Caller must hold the write lock (see Update).
func (ob *OrderBook) InsertLocked(order *models.Order) {
	if order.Side == models.Buy {
		i := sort.Search(len(ob.BuyOrders), func(i int) bool { return ob.BuyOrders[i].Price < order.Price })
		ob.BuyOrders = insertAt(ob.BuyOrders, i, order)
	} else {
		i := sort.Search(len(ob.SellOrders), func(i int) bool { return ob.SellOrders[i].Price > order.Price })
		ob.SellOrders = insertAt(ob.SellOrders, i, order)
	}
}

// PeekLocked returns the best order on a side, or nil. Caller must hold the lock.
func (ob *OrderBook) PeekLocked(side models.Side) *models.Order {
	q := ob.side(side)
	if len(*q) == 0 {
		return nil
	}
	return (*q)[0]
}

// PopLocked removes the best order on a side. Caller must hold the lock.
func (ob *OrderBook) PopLocked(side models.Side) {
	q := ob.side(side)
	if len(*q) > 0 {
		(*q)[0] = nil
		*q = (*q)[1:]
	}
}

func (ob *OrderBook) side(s models.Side) *[]*models.Order {
	if s == models.Buy {
		return &ob.BuyOrders
	}
	return &ob.SellOrders
}

func insertAt(s []*models.Order, i int, o *models.Order) []*models.Order {
	s = append(s, nil)
	copy(s[i+1:], s[i:])
	s[i] = o
	return s
}

func copyOrders(src []*models.Order) []*models.Order {
	out := make([]*models.Order, len(src))
	for i, o := range src {
		c := *o
		out[i] = &c
	}
	return out
}

// GetBuyOrders returns a point-in-time copy of the bids (thread-safe).
func (ob *OrderBook) GetBuyOrders() []*models.Order {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return copyOrders(ob.BuyOrders)
}

// GetSellOrders returns a point-in-time copy of the asks (thread-safe).
func (ob *OrderBook) GetSellOrders() []*models.Order {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return copyOrders(ob.SellOrders)
}

// RemoveOrder removes an order by ID and returns it, or nil if not resting.
func (ob *OrderBook) RemoveOrder(orderID string) *models.Order {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	return ob.RemoveLocked(orderID)
}

// RemoveLocked is RemoveOrder for callers already holding the lock.
func (ob *OrderBook) RemoveLocked(orderID string) *models.Order {
	for _, q := range []*[]*models.Order{&ob.BuyOrders, &ob.SellOrders} {
		for i, o := range *q {
			if o.ID == orderID {
				*q = append((*q)[:i], (*q)[i+1:]...)
				return o
			}
		}
	}
	return nil
}

// GetBestBid returns the highest buy price, or 0 if there are no bids.
func (ob *OrderBook) GetBestBid() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if len(ob.BuyOrders) == 0 {
		return 0
	}
	return ob.BuyOrders[0].Price
}

// GetBestAsk returns the lowest sell price, or 0 if there are no asks.
func (ob *OrderBook) GetBestAsk() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if len(ob.SellOrders) == 0 {
		return 0
	}
	return ob.SellOrders[0].Price
}

// GetSpread returns the bid-ask spread, or 0 if either side is empty.
func (ob *OrderBook) GetSpread() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if len(ob.BuyOrders) == 0 || len(ob.SellOrders) == 0 {
		return 0
	}
	return models.RoundPrice(ob.SellOrders[0].Price - ob.BuyOrders[0].Price)
}

// GetMarketDepth returns copies of up to n best orders on each side.
func (ob *OrderBook) GetMarketDepth(n int) ([]*models.Order, []*models.Order) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return copyOrders(ob.BuyOrders[:min(n, len(ob.BuyOrders))]),
		copyOrders(ob.SellOrders[:min(n, len(ob.SellOrders))])
}

// Levels aggregates the book into up to n price levels per side (level 2).
func (ob *OrderBook) Levels(n int) (bids, asks []models.PriceLevel) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return aggregate(ob.BuyOrders, n), aggregate(ob.SellOrders, n)
}

func aggregate(orders []*models.Order, n int) []models.PriceLevel {
	levels := make([]models.PriceLevel, 0, n)
	for _, o := range orders {
		if k := len(levels); k > 0 && levels[k-1].Price == o.Price {
			levels[k-1].Quantity += o.RemainingQty()
			levels[k-1].Orders++
			continue
		}
		if len(levels) == n {
			break
		}
		levels = append(levels, models.PriceLevel{Price: o.Price, Quantity: o.RemainingQty(), Orders: 1})
	}
	return levels
}

// Len returns the number of resting orders on each side.
func (ob *OrderBook) Len() (bids, asks int) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return len(ob.BuyOrders), len(ob.SellOrders)
}
