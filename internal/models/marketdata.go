package models

import "time"

// PriceLevel is an aggregated price level in the book.
type PriceLevel struct {
	Price    float64 `json:"price"`
	Quantity int64   `json:"quantity"`
	Orders   int     `json:"orders"`
}

// BookSnapshot is a level-2 market data view of a symbol.
type BookSnapshot struct {
	Symbol     string       `json:"symbol"`
	Bids       []PriceLevel `json:"bids"`
	Asks       []PriceLevel `json:"asks"`
	BestBid    float64      `json:"best_bid"`
	BestAsk    float64      `json:"best_ask"`
	Spread     float64      `json:"spread"`
	LastPrice  float64      `json:"last_price"`
	Open       float64      `json:"open"`
	High       float64      `json:"high"`
	Low        float64      `json:"low"`
	Volume     int64        `json:"volume"`
	TradeCount int64        `json:"trade_count"`
	Timestamp  time.Time    `json:"timestamp"`
}
