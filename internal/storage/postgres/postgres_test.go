package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/risk"
)

// openTestStore connects to a throwaway database and empties it. Set
// TEST_DATABASE_URL to run these tests; they are skipped otherwise.
func openTestStore(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, err := Open(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if _, err := s.pool.Exec(context.Background(), `TRUNCATE orders, trades, account_limits`); err != nil {
		t.Fatal(err)
	}
	return s
}

func orderEvent(o models.Order) events.Event {
	return events.Event{Type: events.OrderUpdate, Symbol: o.Symbol, Data: o}
}

func tradeEvent(tr models.Trade) events.Event {
	return events.Event{Type: events.TradeUpdate, Symbol: tr.Symbol, Data: tr}
}

func testOrder(id string, seq uint64) models.Order {
	now := time.Now().UTC().Truncate(time.Microsecond)
	return models.Order{ID: id, AccountID: "alice", Symbol: "AAPL", Side: models.Buy, Type: models.Limit,
		Price: 190.25, Quantity: 100, Status: models.New, Seq: seq, CreatedAt: now, UpdatedAt: now}
}

func write(t *testing.T, s *Store, evs ...events.Event) {
	t.Helper()
	if err := s.WriteBatch(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
}

// Kafka delivers at least once, so an old event can arrive after a newer one.
// It must not move an order backwards or reopen it.
func TestReplayedEventsDoNotRewindOrders(t *testing.T) {
	s := openTestStore(t)
	fresh := testOrder("O-1", 1)
	partial := fresh
	partial.FilledQty, partial.AvgFillPrice, partial.Status = 40, 190.25, models.PartiallyFilled
	done := partial
	done.Status = models.Cancelled

	write(t, s, orderEvent(fresh), orderEvent(partial))
	write(t, s, orderEvent(fresh)) // stale
	open, err := s.OpenOrders(context.Background())
	if err != nil || len(open) != 1 || open[0].FilledQty != 40 {
		t.Fatalf("stale event rewound the order: %+v %v", open, err)
	}
	// Newest and stale states in one batch, in either order.
	write(t, s, orderEvent(partial), orderEvent(done), orderEvent(fresh))
	write(t, s, orderEvent(fresh), orderEvent(partial)) // full replay
	if open, _ = s.OpenOrders(context.Background()); len(open) != 0 {
		t.Fatalf("replay reopened a cancelled order: %+v", open)
	}
}

func TestLatestOnlyKeepsNewestStatePerOrder(t *testing.T) {
	a, b := testOrder("A", 1), testOrder("B", 2)
	a2 := a
	a2.FilledQty, a2.Status = 100, models.Filled
	tr := tradeEvent(models.Trade{ID: "T-1"})
	got := latestOnly([]events.Event{orderEvent(a), orderEvent(b), tr, orderEvent(a2), orderEvent(a)})
	if len(got) != 3 || got[0].Data.(models.Order).Status != models.Filled || got[2].Data.(models.Trade).ID != "T-1" {
		t.Fatalf("unexpected events: %+v", got)
	}
}

// Regression: trade IDs end in a counter and were sorted as text, so trades
// sharing a timestamp (one order sweeping the book) came back as 1, 10, 11, 2.
func TestTradesComeBackInExecutionOrder(t *testing.T) {
	s := openTestStore(t)
	at := time.Now().UTC().Truncate(time.Microsecond)
	var evs []events.Event
	for i := 1; i <= 12; i++ {
		tr := models.Trade{ID: fmt.Sprintf("T-abc-%d", i), Symbol: "AAPL", Price: 100 + float64(i), Quantity: 1,
			BuyOrderID: "b", SellOrderID: "s", BuyAccountID: "x", SellAccountID: "y", TakerSide: models.Buy, Timestamp: at}
		evs = append(evs, tradeEvent(tr))
	}
	write(t, s, evs...)
	write(t, s, evs...) // duplicates are ignored

	check := func(name string, got []models.Trade, first int) {
		t.Helper()
		for i, tr := range got {
			if want := fmt.Sprintf("T-abc-%d", first+i); tr.ID != want {
				t.Fatalf("%s[%d] = %s, want %s", name, i, tr.ID, want)
			}
		}
	}
	var all []models.Trade
	n, err := s.EachTrade(context.Background(), func(tr models.Trade) { all = append(all, tr) })
	if err != nil || n != 12 {
		t.Fatalf("EachTrade: %d %v", n, err)
	}
	check("EachTrade", all, 1)
	recent, err := s.RecentTrades(context.Background(), 5)
	if err != nil || len(recent) != 5 {
		t.Fatalf("RecentTrades: %d %v", len(recent), err)
	}
	check("RecentTrades", recent, 8)
}

// Regression: one event PostgreSQL rejects used to block every event with it.
func TestBadEventDoesNotBlockTheBatch(t *testing.T) {
	s := openTestStore(t)
	bad := testOrder("O-1", 1)
	bad.AccountID = "a\x00b"
	write(t, s, orderEvent(bad), orderEvent(testOrder("O-2", 2)))
	open, err := s.OpenOrders(context.Background())
	if err != nil || len(open) != 1 || open[0].ID != "O-2" {
		t.Fatalf("good event not persisted: %+v %v", open, err)
	}
}

func TestLimitsSeqAndDailyNotional(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	want := risk.Limits{MaxOrderQty: 5, MaxOrderNotional: 10.5, MaxPosition: 7, MaxOpenOrders: 3, PriceBandPct: 2.5, TradingEnabled: true}
	for range 2 {
		if err := s.SaveLimits(ctx, "alice", want); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := s.AllLimits(ctx); err != nil || got["alice"] != want {
		t.Fatalf("limits: %+v %v", got, err)
	}

	rejected := testOrder("O-9", 9)
	rejected.Status = models.Rejected
	write(t, s, orderEvent(testOrder("O-1", 1)), orderEvent(rejected))
	if seq, err := s.MaxSeq(ctx); err != nil || seq != 9 {
		t.Fatalf("max seq = %d %v", seq, err)
	}
	daily, err := s.DailyNotional(ctx, map[string]float64{"AAPL": 0.5})
	if err != nil || daily["alice"] != 190.25*100*0.5 {
		t.Fatalf("daily notional: %v %v", daily, err)
	}
}

// flakyStore fails its first writes, like a database that is restarting.
type flakyStore struct {
	mu       sync.Mutex
	failures int
	got      []events.Event
}

func (f *flakyStore) WriteBatch(_ context.Context, evs []events.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failures > 0 {
		f.failures--
		return errors.New("connection refused")
	}
	f.got = append(f.got, evs...)
	return nil
}

// Regression: a failed write used to discard the whole batch.
func TestAsyncWriterRetriesFailedBatches(t *testing.T) {
	store := &flakyStore{failures: 2}
	w := NewAsyncWriter(store, 100)
	for i := range 10 {
		w.Publish(orderEvent(testOrder(fmt.Sprintf("O-%d", i), uint64(i))))
	}
	w.Close()
	if len(store.got) != 10 {
		t.Fatalf("persisted %d of 10 events", len(store.got))
	}
}
