package orderbook

import (
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/models"
)

func TestNewOrderBook(t *testing.T) {
	book := NewOrderBook()
	if book == nil {
		t.Error("Expected new order book, got nil")
	}
	if len(book.BuyOrders) != 0 || len(book.SellOrders) != 0 {
		t.Error("Expected empty order book")
	}
}

func TestAddOrder_Buy(t *testing.T) {
	book := NewOrderBook()
	order := &models.Order{ID: "ORD-1", Symbol: "AAPL", Side: models.Buy, Price: 190, Quantity: 100}
	book.AddOrder(order)

	if len(book.BuyOrders) != 1 || book.BuyOrders[0] != order {
		t.Error("Buy order not added correctly")
	}
	if len(book.SellOrders) != 0 {
		t.Error("Sell orders should be empty")
	}
}

func TestAddOrder_Sell(t *testing.T) {
	book := NewOrderBook()
	order := &models.Order{ID: "ORD-2", Symbol: "AAPL", Side: models.Sell, Price: 190, Quantity: 100}
	book.AddOrder(order)

	if len(book.SellOrders) != 1 || book.SellOrders[0] != order {
		t.Error("Sell order not added correctly")
	}
	if len(book.BuyOrders) != 0 {
		t.Error("Buy orders should be empty")
	}
}

func TestAddOrder_Sorting_Buy(t *testing.T) {
	book := NewOrderBook()
	highPriceOrder := &models.Order{ID: "ORD-H", Symbol: "AAPL", Side: models.Buy, Price: 190, Quantity: 100}
	lowPriceOrder := &models.Order{ID: "ORD-L", Symbol: "AAPL", Side: models.Buy, Price: 180, Quantity: 100}

	book.AddOrder(lowPriceOrder)
	book.AddOrder(highPriceOrder)

	if book.BuyOrders[0].Price != 190 {
		t.Error("Highest buy order should be at index 0")
	}
	if book.BuyOrders[1].Price != 180 {
		t.Error("Lowest buy order should be at index 1")
	}
}

func TestAddOrder_Sorting_Sell(t *testing.T) {
	book := NewOrderBook()
	highPriceOrder := &models.Order{ID: "ORD-H", Symbol: "AAPL", Side: models.Sell, Price: 190, Quantity: 100}
	lowPriceOrder := &models.Order{ID: "ORD-L", Symbol: "AAPL", Side: models.Sell, Price: 180, Quantity: 100}

	book.AddOrder(lowPriceOrder)
	book.AddOrder(highPriceOrder)

	if book.SellOrders[0].Price != 180 {
		t.Error("Lowest sell order should be at index 0")
	}
	if book.SellOrders[1].Price != 190 {
		t.Error("Highest sell order should be at index 1")
	}
}

func TestRemoveOrder_Buy(t *testing.T) {
	book := NewOrderBook()
	order := &models.Order{ID: "ORD-1", Symbol: "AAPL", Side: models.Buy, Price: 190, Quantity: 100}
	book.AddOrder(order)
	book.RemoveOrder("ORD-1")

	if len(book.BuyOrders) != 0 {
		t.Error("Buy order should be removed")
	}
}

func TestRemoveOrder_Sell(t *testing.T) {
	book := NewOrderBook()
	order := &models.Order{ID: "ORD-2", Symbol: "AAPL", Side: models.Sell, Price: 190, Quantity: 100}
	book.AddOrder(order)
	book.RemoveOrder("ORD-2")

	if len(book.SellOrders) != 0 {
		t.Error("Sell order should be removed")
	}
}

func TestGetBestBid_Empty(t *testing.T) {
	book := NewOrderBook()
	bestBid := book.GetBestBid()
	if bestBid != 0 {
		t.Error("Expected 0 for empty best bid")
	}
}

func TestGetBestBid_NonEmpty(t *testing.T) {
	book := NewOrderBook()
	order := &models.Order{ID: "ORD-1", Symbol: "AAPL", Side: models.Buy, Price: 190, Quantity: 100}
	book.AddOrder(order)

	if book.GetBestBid() != 190 {
		t.Error("Expected best bid 190")
	}
}

func TestGetBestAsk_Empty(t *testing.T) {
	book := NewOrderBook()
	bestAsk := book.GetBestAsk()
	if bestAsk != 0 {
		t.Error("Expected 0 for empty best ask")
	}
}

func TestGetBestAsk_NonEmpty(t *testing.T) {
	book := NewOrderBook()
	order := &models.Order{ID: "ORD-2", Symbol: "AAPL", Side: models.Sell, Price: 190, Quantity: 100}
	book.AddOrder(order)

	if book.GetBestAsk() != 190 {
		t.Error("Expected best ask 190")
	}
}

func TestGetSpread_Empty(t *testing.T) {
	book := NewOrderBook()
	spread := book.GetSpread()
	if spread != 0 {
		t.Error("Expected 0 for empty spread")
	}
}

func TestGetSpread_NonEmpty(t *testing.T) {
	book := NewOrderBook()
	buyOrder := &models.Order{ID: "ORD-1", Symbol: "AAPL", Side: models.Buy, Price: 180, Quantity: 100}
	sellOrder := &models.Order{ID: "ORD-2", Symbol: "AAPL", Side: models.Sell, Price: 185, Quantity: 100}
	book.AddOrder(buyOrder)
	book.AddOrder(sellOrder)

	if book.GetSpread() != 5 {
		t.Errorf("Expected spread 5, got %.2f", book.GetSpread())
	}
}

func TestGetMarketDepth(t *testing.T) {
	book := NewOrderBook()
	for i := 0; i < 5; i++ {
		buyOrder := &models.Order{ID: "BUY-" + string(rune('0'+i)), Symbol: "AAPL", Side: models.Buy, Price: 200 - float64(i), Quantity: 100}
		book.AddOrder(buyOrder)
		sellOrder := &models.Order{ID: "SELL-" + string(rune('0'+i)), Symbol: "AAPL", Side: models.Sell, Price: 180 + float64(i), Quantity: 100}
		book.AddOrder(sellOrder)
	}

	buyDepth, sellDepth := book.GetMarketDepth(3)
	if len(buyDepth) != 3 {
		t.Error("Expected 3 buy orders in depth")
	}
	if len(sellDepth) != 3 {
		t.Error("Expected 3 sell orders in depth")
	}
	if buyDepth[0].Price != 200 {
		t.Error("Expected highest buy price in depth")
	}
	if sellDepth[0].Price != 180 {
		t.Error("Expected lowest sell price in depth")
	}
}
