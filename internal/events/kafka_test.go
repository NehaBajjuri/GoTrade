package events

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/models"
)

type memStore struct {
	fail bool
	got  map[string]int
}

func (m *memStore) WriteBatch(_ context.Context, evs []Event) error {
	if m.fail {
		return errors.New("database down")
	}
	for _, e := range evs {
		m.got[e.Data.(models.Order).ID]++
	}
	return nil
}

func TestDecodeRoundTrip(t *testing.T) {
	if _, err := Decode([]byte(`{"type":"order","data":"nope"}`)); err == nil {
		t.Fatal("bad payload must fail")
	}
	e, err := Decode([]byte(`{"type":"trade","symbol":"AAPL","data":{"id":"T-1","price":190.25,"quantity":3}}`))
	if tr, ok := e.Data.(models.Trade); err != nil || !ok || tr.Price != 190.25 || tr.Quantity != 3 {
		t.Fatalf("%+v %v", e, err)
	}
}

// Events must survive a consumer that dies while the database is down: offsets
// are committed only after a successful write, so the next one picks them up.
// Set TEST_KAFKA_BROKERS to run it; it is skipped otherwise.
func TestCatchUpAfterCrashLosesNothing(t *testing.T) {
	env := os.Getenv("TEST_KAFKA_BROKERS")
	if env == "" {
		t.Skip("TEST_KAFKA_BROKERS not set")
	}
	brokers := strings.Split(env, ",")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	prefix := fmt.Sprintf("test-%d", time.Now().UnixNano())
	topics := DefaultTopics(prefix)
	if err := EnsureTopics(ctx, brokers, topics, 3); err != nil {
		t.Fatal(err)
	}

	const n = 1000
	pub := NewKafkaPublisher(brokers, topics)
	for i := range n {
		sym := fmt.Sprintf("SYM%d", i%5)
		pub.Publish(Event{Type: OrderUpdate, Symbol: sym, Data: models.Order{ID: fmt.Sprintf("O-%d", i), Symbol: sym}})
	}
	if err := pub.Close(); err != nil { // flushes
		t.Fatal(err)
	}

	// First consumer reads events but cannot save them, then goes away.
	crashed := NewPersister(brokers, prefix, topics, &memStore{fail: true})
	cctx, ccancel := context.WithTimeout(ctx, 10*time.Second)
	crashed.Run(cctx)
	ccancel()
	crashed.Close()

	store := &memStore{got: map[string]int{}}
	p := NewPersister(brokers, prefix, topics, store)
	defer p.Close()
	if _, err := p.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	if len(store.got) != n {
		t.Fatalf("recovered %d of %d events", len(store.got), n)
	}
	if lag, err := p.lag(ctx); err != nil || lag != 0 {
		t.Fatalf("lag after catch-up = %d %v", lag, err)
	}
}
