package matching

import (
	"fmt"
	"sync"
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
)

func limit(id string, side models.Side, price float64, qty int64) *models.Order {
	return &models.Order{ID: id, Symbol: "AAPL", Side: side, Type: models.Limit, Price: price, Quantity: qty}
}

func TestTimePriority_SamePriceFIFO(t *testing.T) {
	e := newTestEngine()
	first := limit("S1", models.Sell, 100, 10)
	second := limit("S2", models.Sell, 100, 10)
	e.SubmitOrder(first)
	e.SubmitOrder(second)

	trades := e.SubmitOrder(limit("B1", models.Buy, 100, 10))
	if len(trades) != 1 || trades[0].SellOrderID != "S1" {
		t.Fatalf("expected the earlier order S1 to fill first, got %+v", trades)
	}
	if first.Status != models.Filled || second.Status != models.New {
		t.Fatalf("unexpected statuses: S1=%s S2=%s", first.Status, second.Status)
	}
}

func TestPricePriority_SweepsLevelsAtMakerPrices(t *testing.T) {
	e := newTestEngine()
	e.SubmitOrder(limit("S1", models.Sell, 101, 10))
	e.SubmitOrder(limit("S2", models.Sell, 100, 10))
	e.SubmitOrder(limit("S3", models.Sell, 102, 10))

	buy := limit("B1", models.Buy, 101.5, 25)
	trades := e.SubmitOrder(buy)

	if len(trades) != 2 {
		t.Fatalf("expected 2 trades, got %d", len(trades))
	}
	if trades[0].Price != 100 || trades[1].Price != 101 {
		t.Fatalf("expected fills at 100 then 101, got %.2f, %.2f", trades[0].Price, trades[1].Price)
	}
	if buy.Status != models.PartiallyFilled || buy.FilledQty != 20 {
		t.Fatalf("expected partially filled 20, got %s %d", buy.Status, buy.FilledQty)
	}
	if buy.AvgFillPrice != 100.5 {
		t.Fatalf("expected avg price 100.50, got %.2f", buy.AvgFillPrice)
	}
	// Remainder rests as the new best bid.
	if e.OrderBook.GetBestBid() != 101.5 {
		t.Fatalf("expected remainder to rest at 101.5, best bid %.2f", e.OrderBook.GetBestBid())
	}
}

func TestMarketOrder_RemainderCancelled(t *testing.T) {
	e := newTestEngine()
	e.SubmitOrder(limit("B1", models.Buy, 99, 30))

	mkt := &models.Order{ID: "M1", Symbol: "AAPL", Side: models.Sell, Type: models.Market, Quantity: 50}
	trades := e.SubmitOrder(mkt)

	if len(trades) != 1 || trades[0].Quantity != 30 {
		t.Fatalf("expected one 30-lot trade, got %+v", trades)
	}
	if mkt.Status != models.Cancelled || mkt.FilledQty != 30 {
		t.Fatalf("expected market remainder cancelled after 30 filled, got %s %d", mkt.Status, mkt.FilledQty)
	}
	if b, a := e.OrderBook.Len(); b != 0 || a != 0 {
		t.Fatalf("market order must never rest; book has %d bids %d asks", b, a)
	}
}

func TestCancelOrder(t *testing.T) {
	e := newTestEngine()
	o := limit("B1", models.Buy, 99, 10)
	e.SubmitOrder(o)

	got, ok := e.CancelOrder("B1")
	if !ok || got.Status != models.Cancelled {
		t.Fatalf("expected cancel to succeed, got ok=%v status=%s", ok, o.Status)
	}
	if _, ok := e.CancelOrder("B1"); ok {
		t.Fatal("second cancel of the same order should fail")
	}
}

func TestTradeCarriesAccounts(t *testing.T) {
	e := newTestEngine()
	maker := limit("S1", models.Sell, 100, 10)
	maker.AccountID = "alice"
	e.SubmitOrder(maker)
	taker := limit("B1", models.Buy, 100, 10)
	taker.AccountID = "bob"
	tr := e.SubmitOrder(taker)[0]
	if tr.BuyAccountID != "bob" || tr.SellAccountID != "alice" || tr.TakerSide != models.Buy {
		t.Fatalf("unexpected trade attribution: %+v", tr)
	}
}

// Quantity is conserved under concurrent submission: every unit bought was sold.
func TestConcurrentSubmission(t *testing.T) {
	e := newTestEngine()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var traded int64
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				side := models.Buy
				if (g+i)%2 == 0 {
					side = models.Sell
				}
				o := limit(fmt.Sprintf("%d-%d", g, i), side, 100+float64(i%5)-2, 10)
				for _, tr := range e.SubmitOrder(o) {
					mu.Lock()
					traded += tr.Quantity
					mu.Unlock()
				}
			}
		}(g)
	}
	wg.Wait()

	var restingBuy, restingSell int64
	for _, o := range e.OrderBook.GetBuyOrders() {
		restingBuy += o.RemainingQty()
	}
	for _, o := range e.OrderBook.GetSellOrders() {
		restingSell += o.RemainingQty()
	}
	total := int64(8 * 500 * 10)
	if traded*2+restingBuy+restingSell != total {
		t.Fatalf("quantity not conserved: traded=%d resting=%d+%d total=%d", traded, restingBuy, restingSell, total)
	}
	if bid, ask := e.OrderBook.GetBestBid(), e.OrderBook.GetBestAsk(); bid != 0 && ask != 0 && bid >= ask {
		t.Fatalf("book is crossed: bid %.2f >= ask %.2f", bid, ask)
	}
}

func BenchmarkSubmitOrder(b *testing.B) {
	e := NewMatchingEngine(orderbook.NewSymbolBook("AAPL"))
	orders := make([]*models.Order, b.N)
	for i := range orders {
		side := models.Buy
		if i%2 == 0 {
			side = models.Sell
		}
		orders[i] = limit(fmt.Sprint(i), side, 100+float64(i%10)-5, 10)
	}
	b.ResetTimer()
	for _, o := range orders {
		e.SubmitOrder(o)
	}
}
