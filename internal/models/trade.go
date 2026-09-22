package models

import "time"

// Trade is an execution between a resting (maker) order and an incoming
// (taker) order. The trade always prints at the maker's price.
type Trade struct {
	ID            string    `json:"id"`
	Symbol        string    `json:"symbol"`
	Price         float64   `json:"price"`
	Quantity      int64     `json:"quantity"`
	BuyOrderID    string    `json:"buy_order_id"`
	SellOrderID   string    `json:"sell_order_id"`
	BuyAccountID  string    `json:"buy_account_id"`
	SellAccountID string    `json:"sell_account_id"`
	TakerSide     Side      `json:"taker_side"`
	Timestamp     time.Time `json:"timestamp"`
}
