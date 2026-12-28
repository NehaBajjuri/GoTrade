package matching

import (
	"fmt"
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
)

// deepEngine returns an engine with n resting asks spread over 100 levels.
func deepEngine(n int) *MatchingEngine {
	e := NewMatchingEngine(orderbook.NewSymbolBook("AAPL"))
	for i := range n {
		e.SubmitOrder(limit(fmt.Sprintf("r%d", i), models.Sell, 101+float64(i%100)/100, 10))
	}
	return e
}

// BenchmarkAddCancel rests an order at a random-ish level and cancels it, at
// several book depths. Most real order flow looks like this.
func BenchmarkAddCancel(b *testing.B) {
	for _, depth := range []int{100, 1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("depth=%d", depth), func(b *testing.B) {
			e := deepEngine(depth)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				e.SubmitOrder(limit("x", models.Sell, 101+float64(i%100)/100, 10))
				e.CancelOrder("x")
			}
		})
	}
}

// BenchmarkSweep matches one market order against 1, 10 or 100 resting orders.
func BenchmarkSweep(b *testing.B) {
	for _, fills := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("fills=%d", fills), func(b *testing.B) {
			e := NewMatchingEngine(orderbook.NewSymbolBook("AAPL"))
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				for i := range fills {
					e.SubmitOrder(limit("m", models.Sell, 100+float64(i)/100, 10))
				}
				taker := &models.Order{ID: "t", Symbol: "AAPL", Side: models.Buy, Type: models.Market, Quantity: int64(fills) * 10}
				b.StartTimer()
				if got := len(e.SubmitOrder(taker)); got != fills {
					b.Fatalf("%d fills", got)
				}
			}
		})
	}
}
