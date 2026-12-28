package matching

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
)

// refBook is a deliberately naive matching engine: an unsorted list, scanned in
// full for the best order every time. It is slow but easy to see is correct.
type refBook struct{ resting []*refOrder }

type refOrder struct {
	id      string
	side    models.Side
	price   float64
	left    int64
	arrival int
}

type refTrade struct {
	maker string
	price float64
	qty   int64
}

func (b *refBook) best(side models.Side) *refOrder {
	var best *refOrder
	for _, o := range b.resting {
		if o.side != side {
			continue
		}
		better := best == nil || (side == models.Sell && o.price < best.price) || (side == models.Buy && o.price > best.price)
		if better || (o.price == best.price && o.arrival < best.arrival) {
			best = o
		}
	}
	return best
}

func (b *refBook) remove(id string) bool {
	n := len(b.resting)
	b.resting = slices.DeleteFunc(b.resting, func(o *refOrder) bool { return o.id == id })
	return len(b.resting) < n
}

func (b *refBook) submit(o *refOrder, market bool) (out []refTrade) {
	for o.left > 0 {
		m := b.best(o.side.Opposite())
		if m == nil || (!market && ((o.side == models.Buy && m.price > o.price) || (o.side == models.Sell && m.price < o.price))) {
			break
		}
		q := min(o.left, m.left)
		o.left -= q
		m.left -= q
		out = append(out, refTrade{m.id, m.price, q})
		if m.left == 0 {
			b.remove(m.id)
		}
	}
	if o.left > 0 && !market {
		b.resting = append(b.resting, o)
	}
	return out
}

// TestAgainstReferenceModel runs random order flow (limit, market and cancel)
// through the engine and the reference model, and requires identical trades,
// in the same order, after every step.
func TestAgainstReferenceModel(t *testing.T) {
	for seed := uint64(1); seed <= 50; seed++ {
		runAgainstModel(t, seed, 2000)
	}
}

func FuzzAgainstReferenceModel(f *testing.F) {
	f.Add(uint64(1))
	f.Fuzz(func(t *testing.T, seed uint64) { runAgainstModel(t, seed, 500) })
}

func runAgainstModel(t *testing.T, seed uint64, steps int) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 0))
	engine := NewMatchingEngine(orderbook.NewSymbolBook("AAPL"))
	ref := &refBook{}

	for i := range steps {
		if i > 0 && rng.IntN(5) == 0 {
			id := fmt.Sprint(rng.IntN(i)) // may be resting, filled or never seen
			_, got := engine.CancelOrder(id)
			if want := ref.remove(id); got != want {
				t.Fatalf("seed %d step %d: cancel %s = %v, want %v", seed, i, id, got, want)
			}
			continue
		}
		side := models.Buy
		if rng.IntN(2) == 0 {
			side = models.Sell
		}
		typ, price := models.Limit, models.RoundPrice(100+float64(rng.IntN(21)-10)*models.TickSize)
		if rng.IntN(10) == 0 {
			typ, price = models.Market, 0
		}
		qty := int64(1 + rng.IntN(50))

		o := &models.Order{ID: fmt.Sprint(i), Symbol: "AAPL", Side: side, Type: typ, Price: price, Quantity: qty}
		trades := engine.SubmitOrder(o)
		want := ref.submit(&refOrder{id: o.ID, side: side, price: price, left: qty, arrival: i}, typ == models.Market)

		if len(trades) != len(want) {
			t.Fatalf("seed %d step %d: %d trades, want %d", seed, i, len(trades), len(want))
		}
		for k, tr := range trades {
			maker := tr.SellOrderID
			if side == models.Sell {
				maker = tr.BuyOrderID
			}
			if got := (refTrade{maker, tr.Price, tr.Quantity}); got != want[k] {
				t.Fatalf("seed %d step %d trade %d: %+v, want %+v", seed, i, k, got, want[k])
			}
		}
		bids, asks := engine.OrderBook.Len()
		if bids+asks != len(ref.resting) {
			t.Fatalf("seed %d step %d: %d resting, want %d", seed, i, bids+asks, len(ref.resting))
		}
	}
}
