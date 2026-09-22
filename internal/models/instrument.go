package models

// Instrument describes a tradable symbol. Quantities in GoTrade are integers;
// LotSize is how much of the asset one quantity unit represents (1 share for
// stocks, 0.00001 BTC for BTCUSDT). Money amounts are price x qty x LotSize.
type Instrument struct {
	Symbol  string  `json:"symbol"`
	LotSize float64 `json:"lot_size"`
}

// Notional is the money value of qty units at price.
func Notional(price float64, qty int64, lot float64) float64 {
	if lot <= 0 {
		lot = 1
	}
	return price * float64(qty) * lot
}
