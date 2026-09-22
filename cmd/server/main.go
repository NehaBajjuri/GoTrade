package main

import (
	"fmt"

	"github.com/NehaBajjuri/gotrade/internal/matching"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
)

func main() {
	// Create an empty order book
	book := orderbook.NewOrderBook()

	// Create matching engine
	engine := matching.NewMatchingEngine(book)

	// Add BUY order to the order book
	buyOrder := &models.Order{
		ID:       "BUY-1",
		Symbol:   "AAPL",
		Side:     models.Buy,
		Type:     models.Limit,
		Price:    190,
		Quantity: 100,
		Status:   models.New,
	}

	book.AddOrder(buyOrder)

	fmt.Println("Before trade:")
	fmt.Println("Buy quantity:", buyOrder.Quantity-buyOrder.FilledQty)

	// Create incoming SELL order
	sellOrder := &models.Order{
		ID:       "SELL-1",
		Symbol:   "AAPL",
		Side:     models.Sell,
		Type:     models.Limit,
		Price:    190,
		Quantity: 50,
		Status:   models.New,
	}

	// Send SELL order to matching engine
	trades := engine.SubmitOrder(sellOrder)

	// Print generated trades
	for _, trade := range trades {
		fmt.Printf(
			"Trade %s: %s %d @ %.2f\n",
			trade.ID,
			trade.Symbol,
			trade.Quantity,
			trade.Price,
		)
	}

	fmt.Println("\nAfter trade:")
	fmt.Println("Buy filled:", buyOrder.FilledQty)
	fmt.Println("Sell filled:", sellOrder.FilledQty)
	fmt.Println("Remaining buy:", buyOrder.Quantity-buyOrder.FilledQty)
	fmt.Println("Remaining sell:", sellOrder.Quantity-sellOrder.FilledQty)
}
