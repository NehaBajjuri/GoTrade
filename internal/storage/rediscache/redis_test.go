package rediscache

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/models"
)

// openTestCache connects to a throwaway Redis and flushes it. Set
// TEST_REDIS_ADDR to run these tests; they are skipped otherwise.
func openTestCache(t *testing.T) *Cache {
	t.Helper()
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set")
	}
	c, err := Open(context.Background(), addr, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	return c
}

// However many copies of a request race, exactly one may place the order.
func TestClaimHasOneWinner(t *testing.T) {
	c := openTestCache(t)
	defer c.Close()
	var wins atomic.Int64
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if _, ok, err := c.Claim(context.Background(), "alice", "c1", "O-1"); err != nil {
				t.Error(err)
			} else if ok {
				wins.Add(1)
			}
		})
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d claims won, want 1", wins.Load())
	}
	if _, ok, _ := c.Claim(context.Background(), "bob", "c1", "O-2"); !ok {
		t.Fatal("the same client order ID on another account must be free")
	}
}

func TestPositionsAndBookSurviveRestart(t *testing.T) {
	c := openTestCache(t)
	for range 3 {
		c.Publish(events.Event{Type: events.TradeUpdate, Data: models.Trade{Symbol: "AAPL", Quantity: 10, BuyAccountID: "alice", SellAccountID: "bob"}})
	}
	c.Publish(events.Event{Type: events.BookUpdate, Data: models.BookSnapshot{Symbol: "AAPL", LastPrice: 101}})
	c.Close() // flushes

	c2, err := Open(context.Background(), os.Getenv("TEST_REDIS_ADDR"), "")
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	pos, err := c2.Positions(context.Background())
	if err != nil || pos["alice"]["AAPL"] != 30 || pos["bob"]["AAPL"] != -30 {
		t.Fatalf("positions: %v %v", pos, err)
	}
	if b, err := c2.Book(context.Background(), "AAPL"); err != nil || b.LastPrice != 101 {
		t.Fatalf("book: %+v %v", b, err)
	}
}
