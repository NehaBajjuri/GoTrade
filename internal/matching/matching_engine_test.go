package matching

import (
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
)

func newTestEngine() *MatchingEngine {
	return NewMatchingEngine(orderbook.NewOrderBook())
}

func TestFullFill_LimitOrder(t *testing.T) {
	engine := newTestEngine()

	// Resting buy order
	buyOrder := &models.Order{ID: "BUY-1", Symbol: "AAPL", Side: models.Buy, Type: models.Limit, Price: 190, Quantity: 100, Status: models.New}
	engine.OrderBook.AddOrder(buyOrder)

	// Incoming sell order that exactly matches the buy order
	sellOrder := &models.Order{ID: "SELL-1", Symbol: "AAPL", Side: models.Sell, Type: models.Limit, Price: 190, Quantity: 100, Status: models.New}
	trades := engine.SubmitOrder(sellOrder)

	if len(trades) != 1 {
		t.Fatalf("Expected 1 trade, got %d", len(trades))
	}
	if trades[0].Quantity != 100 {
		t.Errorf("Expected trade quantity 100, got %d", trades[0].Quantity)
	}
	if trades[0].Price != 190 {
		t.Errorf("Expected trade price 190, got %.2f", trades[0].Price)
	}
	if buyOrder.FilledQty != 100 {
		t.Errorf("Expected buy order fully filled, got filled %d", buyOrder.FilledQty)
	}
	if !buyOrder.IsFullyFilled() {
		t.Error("Expected buy order to be fully filled")
	}
}

func TestPartialFill_LimitOrder(t *testing.T) {
	engine := newTestEngine()

	// Resting buy order (larger than incoming sell)
	buyOrder := &models.Order{ID: "BUY-1", Symbol: "AAPL", Side: models.Buy, Type: models.Limit, Price: 190, Quantity: 100, Status: models.New}
	engine.OrderBook.AddOrder(buyOrder)

	// Incoming sell order (smaller than resting buy)
	sellOrder := &models.Order{ID: "SELL-1", Symbol: "AAPL", Side: models.Sell, Type: models.Limit, Price: 190, Quantity: 50, Status: models.New}
	trades := engine.SubmitOrder(sellOrder)

	if len(trades) != 1 {
		t.Fatalf("Expected 1 trade, got %d", len(trades))
	}
	if trades[0].Quantity != 50 {
		t.Errorf("Expected trade quantity 50, got %d", trades[0].Quantity)
	}
	if sellOrder.FilledQty != 50 {
		t.Errorf("Expected sell order fully filled, got filled %d", sellOrder.FilledQty)
	}
	if buyOrder.FilledQty != 50 {
		t.Errorf("Expected buy order partially filled, got filled %d", buyOrder.FilledQty)
	}
	if buyOrder.RemainingQty() != 50 {
		t.Errorf("Expected 50 remaining on buy order, got %d", buyOrder.RemainingQty())
	}
	// Buy order should still be on the book (partial fill)
	if len(engine.OrderBook.GetBuyOrders()) != 1 {
		t.Error("Expected buy order to remain on the book after partial fill")
	}
}

func TestNoMatch_PriceDoesNotCross(t *testing.T) {
	engine := newTestEngine()

	// Resting buy order at 180
	buyOrder := &models.Order{ID: "BUY-1", Symbol: "AAPL", Side: models.Buy, Type: models.Limit, Price: 180, Quantity: 100, Status: models.New}
	engine.OrderBook.AddOrder(buyOrder)

	// Incoming sell order at 190 (above buy price - no match)
	sellOrder := &models.Order{ID: "SELL-1", Symbol: "AAPL", Side: models.Sell, Type: models.Limit, Price: 190, Quantity: 50, Status: models.New}
	trades := engine.SubmitOrder(sellOrder)

	if len(trades) != 0 {
		t.Errorf("Expected no trades, got %d", len(trades))
	}
	// Both orders should be on the book
	if len(engine.OrderBook.GetBuyOrders()) != 1 {
		t.Error("Expected buy order on the book")
	}
	if len(engine.OrderBook.GetSellOrders()) != 1 {
		t.Error("Expected sell order on the book")
	}
}
