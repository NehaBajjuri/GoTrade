package risk

import (
	"errors"
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/models"
)

var testLimits = Limits{
	MaxOrderQty:      1000,
	MaxOrderNotional: 50_000,
	MaxPosition:      1500,
	MaxOpenOrders:    3,
	MaxDailyNotional: 200_000,
	PriceBandPct:     10,
	TradingEnabled:   true,
}

func order(side models.Side, price float64, qty int64) *models.Order {
	return &models.Order{AccountID: "acct", Symbol: "AAPL", Side: side, Type: models.Limit, Price: price, Quantity: qty}
}

func code(err error) string {
	var re *Error
	if errors.As(err, &re) {
		return re.Code
	}
	return ""
}

func TestRejections(t *testing.T) {
	cases := []struct {
		name string
		o    *models.Order
		ref  float64
		want string
	}{
		{"order qty", order(models.Buy, 10, 1001), 0, CodeMaxOrderQty},
		{"notional", order(models.Buy, 60, 1000), 0, CodeMaxNotional},
		{"price band", order(models.Buy, 120, 10), 100, CodePriceBand},
		{"within band", order(models.Buy, 105, 10), 100, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := NewManager(testLimits)
			if got := code(m.Reserve(c.o, c.ref)); got != c.want {
				t.Fatalf("want %q, got %q", c.want, got)
			}
		})
	}
}

func TestTradingDisabled(t *testing.T) {
	m := NewManager(testLimits)
	l := testLimits
	l.TradingEnabled = false
	m.SetLimits("acct", l)
	if got := code(m.Reserve(order(models.Buy, 10, 1), 0)); got != CodeTradingDisabled {
		t.Fatalf("want TRADING_DISABLED, got %q", got)
	}
}

func TestPositionLimitCountsOpenOrders(t *testing.T) {
	m := NewManager(testLimits)
	if err := m.Reserve(order(models.Buy, 10, 1000), 0); err != nil {
		t.Fatal(err)
	}
	// 1000 open + 600 new = 1600 worst-case long > 1500.
	if got := code(m.Reserve(order(models.Buy, 10, 600), 0)); got != CodeMaxPosition {
		t.Fatalf("want MAX_POSITION, got %q", got)
	}
	// Selling reduces exposure and is allowed.
	if err := m.Reserve(order(models.Sell, 10, 600), 0); err != nil {
		t.Fatalf("sell should pass: %v", err)
	}
}

func TestFillsAndRelease(t *testing.T) {
	m := NewManager(testLimits)
	o := order(models.Buy, 10, 1000)
	if err := m.Reserve(o, 0); err != nil {
		t.Fatal(err)
	}
	m.ApplyFill("acct", "AAPL", models.Buy, 400, 10)
	o.FilledQty = 400
	m.OrderDone(o) // cancel the remaining 600

	v := m.Account("acct")
	if v.OpenOrders != 0 || len(v.Positions) != 1 {
		t.Fatalf("unexpected view: %+v", v)
	}
	if p := v.Positions[0]; p.Net != 400 || p.OpenBuy != 0 || p.AvgCost != 10 {
		t.Fatalf("unexpected position: %+v", p)
	}
}

func TestRealizedPnL(t *testing.T) {
	m := NewManager(testLimits)
	m.ApplyFill("acct", "AAPL", models.Buy, 100, 10)
	m.ApplyFill("acct", "AAPL", models.Buy, 100, 12)
	m.ApplyFill("acct", "AAPL", models.Sell, 150, 13)
	p := m.Account("acct").Positions[0]
	if p.Net != 50 || p.AvgCost != 11 || p.RealizedPnL != 300 {
		t.Fatalf("unexpected position: %+v", p)
	}
}

func TestMaxOpenOrders(t *testing.T) {
	m := NewManager(testLimits)
	for i := 0; i < 3; i++ {
		if err := m.Reserve(order(models.Buy, 10, 1), 0); err != nil {
			t.Fatal(err)
		}
	}
	if got := code(m.Reserve(order(models.Buy, 10, 1), 0)); got != CodeMaxOpenOrders {
		t.Fatalf("want MAX_OPEN_ORDERS, got %q", got)
	}
}

func TestLotSizeScalesMoney(t *testing.T) {
	m := NewManager(Limits{MaxOrderNotional: 1000, TradingEnabled: true})
	m.SetLotSize("BTCUSDT", 0.00001)
	btc := func(side models.Side, units int64) *models.Order {
		return &models.Order{AccountID: "acct", Symbol: "BTCUSDT", Side: side, Type: models.Limit, Price: 50000, Quantity: units}
	}
	// 1,000 units = 0.01 BTC = $500: within a $1,000 limit.
	if err := m.Reserve(btc(models.Buy, 1000), 0); err != nil {
		t.Fatalf("0.01 BTC should pass: %v", err)
	}
	// 3,000 units = 0.03 BTC = $1,500: over the limit.
	if got := code(m.Reserve(btc(models.Buy, 3000), 0)); got != CodeMaxNotional {
		t.Fatalf("want MAX_ORDER_NOTIONAL, got %q", got)
	}
	// Buy 0.01 BTC at 50,000 and sell it at 51,000: $10 profit, not $1,000,000.
	m.ApplyFill("acct", "BTCUSDT", models.Buy, 1000, 50000)
	m.ApplyFill("acct", "BTCUSDT", models.Sell, 1000, 51000)
	for _, p := range m.Account("acct").Positions {
		if p.Symbol == "BTCUSDT" && p.RealizedPnL != 10 {
			t.Fatalf("realized P&L = %v, want 10", p.RealizedPnL)
		}
	}
}
