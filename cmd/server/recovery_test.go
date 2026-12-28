package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/oms"
	"github.com/NehaBajjuri/gotrade/internal/risk"
	"github.com/NehaBajjuri/gotrade/internal/storage/postgres"
)

// TestRestartRestoresExactState trades randomly, restarts from PostgreSQL, and
// requires the same books, positions, average costs, P&L and usage of limits.
func TestRestartRestoresExactState(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	store, err := postgres.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, `TRUNCATE orders, trades, account_limits`); err != nil {
		t.Fatal(err)
	}

	symbols := []string{"AAPL", "BTCUSDT"}
	lots := map[string]float64{"BTCUSDT": 0.00001}
	start := func(pub events.Publisher) *oms.Service {
		return oms.New(oms.Config{Symbols: symbols, Publisher: pub, LotSizes: lots,
			Risk: risk.NewManager(risk.Limits{TradingEnabled: true})})
	}

	writer := postgres.NewAsyncWriter(store, 1<<16)
	before := start(writer)
	rng := rand.New(rand.NewPCG(7, 0))
	var ids []string
	for range 5000 {
		if len(ids) > 0 && rng.IntN(6) == 0 {
			before.CancelOrder(ctx, ids[rng.IntN(len(ids))]) // may already be closed
			continue
		}
		req := oms.OrderRequest{
			AccountID: fmt.Sprintf("acct-%d", rng.IntN(4)), Symbol: symbols[rng.IntN(2)], Side: models.Buy,
			Type: models.Limit, Price: 100 + float64(rng.IntN(40))/4, Quantity: int64(1 + rng.IntN(200)),
		}
		if rng.IntN(2) == 0 {
			req.Side = models.Sell
		}
		o, err := before.PlaceOrder(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, o.ID)
	}
	writer.Close()

	after := start(nil)
	if err := recoverState(ctx, after, after.Risk(), store, nil, lots); err != nil {
		t.Fatal(err)
	}

	for i := range 4 {
		acct := fmt.Sprintf("acct-%d", i)
		if b, a := before.Risk().Account(acct), after.Risk().Account(acct); !reflect.DeepEqual(b, a) {
			t.Errorf("%s differs\nbefore %+v\nafter  %+v", acct, b, a)
		}
	}
	for _, sym := range symbols {
		b, _ := before.Book(sym, 1000)
		a, _ := after.Book(sym, 1000)
		if len(b.Bids) == 0 || !reflect.DeepEqual(b.Bids, a.Bids) || !reflect.DeepEqual(b.Asks, a.Asks) || b.LastPrice != a.LastPrice {
			t.Errorf("%s book differs\nbefore %+v\nafter  %+v", sym, b, a)
		}
	}
}
