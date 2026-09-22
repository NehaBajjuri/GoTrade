package matching

import (
	"fmt"
	"sync"

	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
)

type MatchingEngine struct {
	OrderBook *orderbook.OrderBook
	mu        sync.RWMutex
}

func NewMatchingEngine(book *orderbook.OrderBook) *MatchingEngine {
	return &MatchingEngine{
		OrderBook: book,
	}
}

func (me *MatchingEngine) SubmitOrder(order *models.Order) []*models.Trade {
	me.mu.Lock()
	defer me.mu.Unlock()

	if order.Type == models.Market {
		return me.matchMarketOrder(order)
	}
	return me.matchLimitOrder(order)
}

func (me *MatchingEngine) CancelOrder(orderID string) bool {
	me.mu.Lock()
	defer me.mu.Unlock()
	me.OrderBook.RemoveOrder(orderID)
	return true
}

func (me *MatchingEngine) matchLimitOrder(order *models.Order) []*models.Trade {
	trades := make([]*models.Trade, 0)

	if order.Side == models.Buy {
		trades = me.matchBuyOrder(order)
	} else {
		trades = me.matchSellOrder(order)
	}

	if order.FilledQty < order.Quantity {
		me.OrderBook.AddOrder(order)
	}
	return trades
}

func (me *MatchingEngine) matchMarketOrder(order *models.Order) []*models.Trade {
	trades := make([]*models.Trade, 0)

	if order.Side == models.Buy {
		for order.Quantity > order.FilledQty && len(me.OrderBook.SellOrders) > 0 {
			bestSell := me.OrderBook.SellOrders[0]
			remainingBuy := order.Quantity - order.FilledQty
			remainingSell := bestSell.Quantity - bestSell.FilledQty
			tradeQuantity := remainingBuy
			if remainingSell < tradeQuantity {
				tradeQuantity = remainingSell
			}
			order.FilledQty += tradeQuantity
			bestSell.FilledQty += tradeQuantity
			trade := &models.Trade{
				ID:          fmt.Sprintf("TRADE-%d", len(trades)+1),
				Symbol:      order.Symbol,
				Price:       bestSell.Price,
				Quantity:    tradeQuantity,
				BuyOrderID:  order.ID,
				SellOrderID: bestSell.ID,
			}
			trades = append(trades, trade)
			if bestSell.FilledQty == bestSell.Quantity {
				me.OrderBook.SellOrders = me.OrderBook.SellOrders[1:]
			}
		}
	} else {
		for order.Quantity > order.FilledQty && len(me.OrderBook.BuyOrders) > 0 {
			bestBuy := me.OrderBook.BuyOrders[0]
			remainingSell := order.Quantity - order.FilledQty
			remainingBuy := bestBuy.Quantity - bestBuy.FilledQty
			tradeQuantity := remainingSell
			if remainingBuy < tradeQuantity {
				tradeQuantity = remainingBuy
			}
			order.FilledQty += tradeQuantity
			bestBuy.FilledQty += tradeQuantity
			trade := &models.Trade{
				ID:          fmt.Sprintf("TRADE-%d", len(trades)+1),
				Symbol:      order.Symbol,
				Price:       bestBuy.Price,
				Quantity:    tradeQuantity,
				BuyOrderID:  bestBuy.ID,
				SellOrderID: order.ID,
			}
			trades = append(trades, trade)
			if bestBuy.FilledQty == bestBuy.Quantity {
				me.OrderBook.BuyOrders = me.OrderBook.BuyOrders[1:]
			}
		}
	}
	return trades
}

func (me *MatchingEngine) matchBuyOrder(order *models.Order) []*models.Trade {
	trades := make([]*models.Trade, 0)
	for order.Quantity > order.FilledQty && len(me.OrderBook.SellOrders) > 0 {
		bestSell := me.OrderBook.SellOrders[0]
		if order.Price < bestSell.Price {
			break
		}
		remainingBuy := order.Quantity - order.FilledQty
		remainingSell := bestSell.Quantity - bestSell.FilledQty
		tradeQuantity := remainingBuy
		if remainingSell < tradeQuantity {
			tradeQuantity = remainingSell
		}
		order.FilledQty += tradeQuantity
		bestSell.FilledQty += tradeQuantity
		trade := &models.Trade{
			ID:          fmt.Sprintf("TRADE-%d", len(trades)+1),
			Symbol:      order.Symbol,
			Price:       bestSell.Price,
			Quantity:    tradeQuantity,
			BuyOrderID:  order.ID,
			SellOrderID: bestSell.ID,
		}
		trades = append(trades, trade)
		if bestSell.FilledQty == bestSell.Quantity {
			me.OrderBook.SellOrders = me.OrderBook.SellOrders[1:]
		}
	}
	return trades
}

func (me *MatchingEngine) matchSellOrder(order *models.Order) []*models.Trade {
	trades := make([]*models.Trade, 0)
	for order.Quantity > order.FilledQty && len(me.OrderBook.BuyOrders) > 0 {
		bestBuy := me.OrderBook.BuyOrders[0]
		if order.Price > bestBuy.Price {
			break
		}
		remainingSell := order.Quantity - order.FilledQty
		remainingBuy := bestBuy.Quantity - bestBuy.FilledQty
		tradeQuantity := remainingSell
		if remainingBuy < tradeQuantity {
			tradeQuantity = remainingBuy
		}
		order.FilledQty += tradeQuantity
		bestBuy.FilledQty += tradeQuantity
		trade := &models.Trade{
			ID:          fmt.Sprintf("TRADE-%d", len(trades)+1),
			Symbol:      order.Symbol,
			Price:       bestBuy.Price,
			Quantity:    tradeQuantity,
			BuyOrderID:  bestBuy.ID,
			SellOrderID: order.ID,
		}
		trades = append(trades, trade)
		if bestBuy.FilledQty == bestBuy.Quantity {
			me.OrderBook.BuyOrders = me.OrderBook.BuyOrders[1:]
		}
	}
	return trades
}
