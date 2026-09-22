package oms

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/risk"
)

type recorder struct {
	mu     sync.Mutex
	events []events.Event
}

func (r *recorder) Publish(e events.Event) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *recorder) count(t events.Type) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.events {
		if e.Type == t {
			n++
		}
	}
	return n
}

func newService(t *testing.T) (*Service, *recorder) {
	t.Helper()
	rec := &recorder{}
	limits := risk.Limits{MaxOrderQty: 1000, MaxPosition: 2000, PriceBandPct: 20, TradingEnabled: true}
	return New(Config{Symbols: []string{"AAPL", "MSFT"}, Risk: risk.NewManager(limits), Publisher: rec}), rec
}

func place(t *testing.T, s *Service, acct string, side models.Side, price float64, qty int64) models.Order {
	t.Helper()
	o, err := s.PlaceOrder(context.Background(), OrderRequest{AccountID: acct, Symbol: "AAPL", Side: side, Type: models.Limit, Price: price, Quantity: qty})
	if err != nil {
		t.Fatalf("place: %v", err)
	}
	return o
}

func TestLifecycleAndPositions(t *testing.T) {
	s, rec := newService(t)
	maker := place(t, s, "alice", models.Sell, 100, 100)
	taker := place(t, s, "bob", models.Buy, 100, 40)

	if taker.Status != models.Filled {
		t.Fatalf("taker should be filled, got %s", taker.Status)
	}
	m, _ := s.GetOrder(maker.ID)
	if m.Status != models.PartiallyFilled || m.FilledQty != 40 {
		t.Fatalf("maker should be partially filled 40, got %s %d", m.Status, m.FilledQty)
	}

	cancelled, err := s.CancelOrder(context.Background(), maker.ID)
	if err != nil || cancelled.Status != models.Cancelled {
		t.Fatalf("cancel failed: %v %s", err, cancelled.Status)
	}
	if _, err := s.CancelOrder(context.Background(), maker.ID); !errors.Is(err, ErrNotCancelable) {
		t.Fatalf("expected ErrNotCancelable, got %v", err)
	}

	alice := s.Risk().Account("alice")
	if alice.OpenOrders != 0 || alice.Positions[0].Net != -40 || alice.Positions[0].OpenSell != 0 {
		t.Fatalf("unexpected alice account: %+v", alice)
	}
	if bob := s.Risk().Account("bob"); bob.Positions[0].Net != 40 {
		t.Fatalf("unexpected bob account: %+v", bob)
	}
	if rec.count(events.TradeUpdate) != 1 || rec.count(events.BookUpdate) != 3 {
		t.Fatalf("unexpected events: %d trades, %d books", rec.count(events.TradeUpdate), rec.count(events.BookUpdate))
	}
	trades, _ := s.RecentTrades("AAPL", 10)
	if len(trades) != 1 || trades[0].Price != 100 {
		t.Fatalf("unexpected trades: %+v", trades)
	}
	book, _ := s.Book("AAPL", 5)
	if book.LastPrice != 100 || book.Volume != 40 || len(book.Asks) != 0 {
		t.Fatalf("unexpected book: %+v", book)
	}
}

func TestRiskRejectionIsRecorded(t *testing.T) {
	s, _ := newService(t)
	o, err := s.PlaceOrder(context.Background(), OrderRequest{AccountID: "a", Symbol: "AAPL", Side: models.Buy, Price: 10, Quantity: 5000})
	var re *risk.Error
	if !errors.As(err, &re) || re.Code != risk.CodeMaxOrderQty {
		t.Fatalf("expected MAX_ORDER_QTY, got %v", err)
	}
	if got, _ := s.GetOrder(o.ID); got.Status != models.Rejected || got.RejectReason == "" {
		t.Fatalf("rejected order not recorded: %+v", got)
	}
}

func TestValidation(t *testing.T) {
	s, _ := newService(t)
	bad := []OrderRequest{
		{Symbol: "AAPL", Side: "BUY", Price: 1, Quantity: 1},
		{AccountID: "a", Symbol: "AAPL", Side: "HOLD", Price: 1, Quantity: 1},
		{AccountID: "a", Symbol: "AAPL", Side: "BUY", Price: 1, Quantity: 0},
		{AccountID: "a", Symbol: "AAPL", Side: "BUY", Price: 0, Quantity: 1},
		{AccountID: "a", Symbol: "AAPL", Side: "BUY", Price: 1.005, Quantity: 1},
	}
	for _, r := range bad {
		var ve *ValidationError
		if _, err := s.PlaceOrder(context.Background(), r); !errors.As(err, &ve) {
			t.Errorf("expected validation error for %+v, got %v", r, err)
		}
	}
	if _, err := s.PlaceOrder(context.Background(), OrderRequest{AccountID: "a", Symbol: "NOPE", Side: "BUY", Price: 1, Quantity: 1}); !errors.Is(err, ErrUnknownSymbol) {
		t.Errorf("expected unknown symbol, got %v", err)
	}
}

func TestClientOrderIDIsIdempotent(t *testing.T) {
	s, _ := newService(t)
	req := OrderRequest{ClientOrderID: "c1", AccountID: "a", Symbol: "AAPL", Side: "BUY", Price: 10, Quantity: 1}
	first, err := s.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	dup, err := s.PlaceOrder(context.Background(), req)
	if !errors.Is(err, ErrDuplicate) || dup.ID != first.ID {
		t.Fatalf("expected duplicate of %s, got %s %v", first.ID, dup.ID, err)
	}
}

func TestRestoreRebuildsBookAndRisk(t *testing.T) {
	s, _ := newService(t)
	err := s.Restore([]models.Order{
		{ID: "O-2", AccountID: "a", Symbol: "AAPL", Side: models.Buy, Type: models.Limit, Price: 99, Quantity: 10, Status: models.New, Seq: 2},
		{ID: "O-1", AccountID: "a", Symbol: "AAPL", Side: models.Buy, Type: models.Limit, Price: 99, Quantity: 10, FilledQty: 4, Status: models.PartiallyFilled, Seq: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	o := place(t, s, "b", models.Sell, 99, 6)
	if o.Status != models.Filled {
		t.Fatalf("expected fill against restored order, got %s", o.Status)
	}
	if first, _ := s.GetOrder("O-1"); first.Status != models.Filled {
		t.Fatalf("time priority should fill O-1 first, got %s", first.Status)
	}
	if v := s.Risk().Account("a"); v.OpenOrders != 1 || v.Positions[0].OpenBuy != 10 {
		t.Fatalf("unexpected restored risk: %+v", v)
	}
}
