package oms

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/risk"
)

// BenchmarkPlaceOrder measures the full in-memory path: validation, risk,
// matching, positions, metrics and book snapshot. Each goroutine alternates
// buy and sell orders that match each other, on one symbol or its own.
func BenchmarkPlaceOrder(b *testing.B) {
	for _, symbols := range []int{1, 8} {
		b.Run(fmt.Sprintf("symbols=%d", symbols), func(b *testing.B) {
			var names []string
			for i := range symbols {
				names = append(names, fmt.Sprintf("SYM%d", i))
			}
			s := New(Config{Symbols: names, Risk: risk.NewManager(risk.Limits{PriceBandPct: 10, TradingEnabled: true})})
			var worker atomic.Int64
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				w := int(worker.Add(1))
				req := OrderRequest{AccountID: fmt.Sprintf("acct-%d", w), Symbol: names[w%symbols], Type: models.Limit, Price: 100, Quantity: 10}
				for i := 0; pb.Next(); i++ {
					req.Side = models.Buy
					if i%2 == 0 {
						req.Side = models.Sell
					}
					if _, err := s.PlaceOrder(context.Background(), req); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
