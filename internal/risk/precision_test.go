package risk

import (
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/models"
)

// Regression: P&L used to be rounded to the cent after every fill, so many
// small fills, each worth less than half a cent, added up to exactly zero.
func TestSmallFillsAccumulatePnL(t *testing.T) {
	m := NewManager(Limits{TradingEnabled: true})
	m.SetLotSize("BTCUSDT", 0.00001)
	m.ApplyFill("a", "BTCUSDT", models.Buy, 200, 50_000)
	for range 100 {
		m.ApplyFill("a", "BTCUSDT", models.Sell, 1, 50_100) // $0.001 profit each
	}
	if got := m.Account("a").Positions[0].RealizedPnL; got != 0.10 {
		t.Fatalf("realized P&L = %v, want 0.10", got)
	}
}

// Regression: the average cost used to be rounded to a tick after every fill,
// so it stuck at the first price instead of moving with later ones.
func TestAverageCostDoesNotDrift(t *testing.T) {
	m := NewManager(Limits{TradingEnabled: true})
	m.ApplyFill("a", "AAPL", models.Buy, 100, 100.00)
	for range 300 {
		m.ApplyFill("a", "AAPL", models.Buy, 1, 100.40)
	}
	// (100*100.00 + 300*100.40) / 400
	if got := m.Account("a").Positions[0].AvgCost; got != 100.30 {
		t.Fatalf("avg cost = %v, want 100.30", got)
	}
}
