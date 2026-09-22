package models

import "time"

type Side string

const (
	Buy  Side = "BUY"
	Sell Side = "SELL"
)

type OrderType string

const (
	Market OrderType = "MARKET"
	Limit  OrderType = "LIMIT"
)

type OrderStatus string

const (
	New             OrderStatus = "NEW"
	PartiallyFilled OrderStatus = "PARTIALLY_FILLED"
	Filled          OrderStatus = "FILLED"
	Cancelled       OrderStatus = "CANCELLED"
	Rejected        OrderStatus = "REJECTED"
)

type Order struct {
	ID        string      `json:"id"`
	Symbol    string      `json:"symbol"`
	Side      Side        `json:"side"`
	Type      OrderType   `json:"type"`
	Price     float64     `json:"price"`
	Quantity  int64       `json:"quantity"`
	FilledQty int64       `json:"filled_quantity"`
	Status    OrderStatus `json:"status"`
	CreatedAt time.Time   `json:"created_at"`
	UpdatedAt time.Time   `json:"updated_at"`
}

func (o *Order) IsFullyFilled() bool {
	return o.FilledQty == o.Quantity
}

func (o *Order) RemainingQty() int64 {
	return o.Quantity - o.FilledQty
}

type Trade struct {
	ID          string    `json:"id"`
	Symbol      string    `json:"symbol"`
	Price       float64   `json:"price"`
	Quantity    int64     `json:"quantity"`
	BuyOrderID  string    `json:"buy_order_id"`
	SellOrderID string    `json:"sell_order_id"`
	Timestamp   time.Time `json:"timestamp"`
}

type OrderBookSnapshot struct {
	Symbol       string      `json:"symbol"`
	BestBid      float64     `json:"best_bid"`
	BestAsk      float64     `json:"best_ask"`
	Spread       float64     `json:"spread"`
	BuyOrders    []*Order    `json:"buy_orders"`
	SellOrders   []*Order    `json:"sell_orders"`
	TotalBuys    int64       `json:"total_buys"`
	TotalSells   int64       `json:"total_sells"`
}
