// OrderStore provides thread-safe access to the order book.
package orderbook

import (
	"sort"
	"sync"

	"github.com/NehaBajjuri/gotrade/internal/models"
)

type OrderBook struct {
	mu       sync.RWMutex
	BuyOrders  []*models.Order
	SellOrders []*models.Order
}

func NewOrderBook() *OrderBook {
	return &OrderBook{
		BuyOrders:  make([]*models.Order, 0),
		SellOrders: make([]*models.Order, 0),
	}
}

func (ob *OrderBook) AddOrder(order *models.Order) {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	if order.Side == models.Buy {
		ob.BuyOrders = append(ob.BuyOrders, order)
		sort.Slice(ob.BuyOrders, func(i, j int) bool {
			return ob.BuyOrders[i].Price > ob.BuyOrders[j].Price
		})
	} else {
		ob.SellOrders = append(ob.SellOrders, order)
		sort.Slice(ob.SellOrders, func(i, j int) bool {
			return ob.SellOrders[i].Price < ob.SellOrders[j].Price
		})
	}
}

// GetBuyOrders returns a snapshot of buy orders (thread-safe).
func (ob *OrderBook) GetBuyOrders() []*models.Order {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	snapshot := make([]*models.Order, len(ob.BuyOrders))
	copy(snapshot, ob.BuyOrders)
	return snapshot
}

// GetSellOrders returns a snapshot of sell orders (thread-safe).
func (ob *OrderBook) GetSellOrders() []*models.Order {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	snapshot := make([]*models.Order, len(ob.SellOrders))
	copy(snapshot, ob.SellOrders)
	return snapshot
}

// RemoveOrder removes an order by ID from the book.
func (ob *OrderBook) RemoveOrder(orderID string) {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	for i, o := range ob.BuyOrders {
		if o.ID == orderID {
			ob.BuyOrders = append(ob.BuyOrders[:i], ob.BuyOrders[i+1:]...)
			return
		}
	}
	for i, o := range ob.SellOrders {
		if o.ID == orderID {
			ob.SellOrders = append(ob.SellOrders[:i], ob.SellOrders[i+1:]...)
			return
		}
	}
}

// GetBestBid returns the highest buy price.
func (ob *OrderBook) GetBestBid() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if len(ob.BuyOrders) == 0 {
		return 0
	}
	return ob.BuyOrders[0].Price
}

// GetBestAsk returns the lowest sell price.
func (ob *OrderBook) GetBestAsk() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if len(ob.SellOrders) == 0 {
		return 0
	}
	return ob.SellOrders[0].Price
}

// GetSpread returns the bid-ask spread.
func (ob *OrderBook) GetSpread() float64 {
	bestBid := ob.GetBestBid()
	bestAsk := ob.GetBestAsk()
	if bestBid == 0 || bestAsk == 0 {
		return 0
	}
	return bestAsk - bestBid
}

// GetMarketDepth returns the top N price levels for each side.
func (ob *OrderBook) GetMarketDepth(n int) ([]*models.Order, []*models.Order) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if n > len(ob.BuyOrders) {
		n = len(ob.BuyOrders)
	}
	if n > len(ob.SellOrders) {
		n = len(ob.SellOrders)
	}
	return ob.BuyOrders[:n], ob.SellOrders[:n]
}
