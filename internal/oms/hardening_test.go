package oms

import (
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/NehaBajjuri/gotrade/internal/metrics"
	"github.com/NehaBajjuri/gotrade/internal/models"
)

// Regression: PostgreSQL cannot store a NUL byte, so an accepted order with
// one in its account ID made the persister retry the same batch forever.
func TestRejectsIDsThatCannotBeStored(t *testing.T) {
	s, _ := newService(t)
	long := make([]byte, 65)
	for i := range long {
		long[i] = 'a'
	}
	for _, bad := range []string{"a\x00b", "a\nb", string(long)} {
		for _, r := range []OrderRequest{
			{AccountID: bad, Symbol: "AAPL", Side: "BUY", Price: 1, Quantity: 1},
			{AccountID: "a", ClientOrderID: bad, Symbol: "AAPL", Side: "BUY", Price: 1, Quantity: 1},
		} {
			var ve *ValidationError
			if _, err := s.PlaceOrder(context.Background(), r); !errors.As(err, &ve) {
				t.Errorf("accepted an unstorable ID: %q / %q", r.AccountID, r.ClientOrderID)
			}
		}
	}
}

func countSeries(c prometheus.Collector) int {
	ch := make(chan prometheus.Metric)
	go func() { c.Collect(ch); close(ch) }()
	n := 0
	for range ch {
		n++
	}
	return n
}

// Regression: invalid orders used the client's symbol as a metric label, so
// anyone could create unlimited Prometheus series.
func TestInvalidOrdersDoNotCreateMetricSeries(t *testing.T) {
	s, _ := newService(t)
	send := func(sym string) {
		s.PlaceOrder(context.Background(), OrderRequest{AccountID: "a", Symbol: sym, Side: "HOLD", Price: 1, Quantity: 1})
	}
	send("X0")
	before := countSeries(metrics.OrdersRejected)
	for _, sym := range []string{"X1", "X2", "X3"} {
		send(sym)
	}
	if after := countSeries(metrics.OrdersRejected); after != before {
		t.Fatalf("series grew from %d to %d", before, after)
	}
}

// Regression: sequence numbers restarted from the newest *open* order, so
// numbers already used by closed orders were handed out again.
func TestSequenceContinuesAfterRestart(t *testing.T) {
	s, _ := newService(t)
	s.RestoreSeq(100)
	if err := s.Restore([]models.Order{{ID: "O-1", AccountID: "a", Symbol: "AAPL", Side: models.Buy, Type: models.Limit, Price: 9, Quantity: 1, Status: models.New, Seq: 5}}); err != nil {
		t.Fatal(err)
	}
	if o := place(t, s, "b", models.Buy, 9, 1); o.Seq != 101 {
		t.Fatalf("seq = %d, want 101", o.Seq)
	}
}
