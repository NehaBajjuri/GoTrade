package models

import (
	"math"
	"testing"
	"time"
)

// Regression: the average used to be rounded to a tick after every partial
// fill, so the error compounded across fills.
func TestAvgFillPriceDoesNotDrift(t *testing.T) {
	o := &Order{Side: Buy, Type: Limit, Price: 101, Quantity: 400}
	o.Fill(100, 100.00, time.Now())
	for range 300 {
		o.Fill(1, 100.40, time.Now())
	}
	if math.Abs(o.AvgFillPrice-100.30) > 1e-6 {
		t.Fatalf("avg fill price = %v, want 100.30", o.AvgFillPrice)
	}
	if o.Status != Filled {
		t.Fatalf("status = %s, want FILLED", o.Status)
	}
}

func TestStatusAndSideHelpers(t *testing.T) {
	for s, want := range map[OrderStatus]bool{New: false, PartiallyFilled: false, Filled: true, Cancelled: true, Rejected: true} {
		if s.Terminal() != want {
			t.Errorf("%s.Terminal() = %v, want %v", s, !want, want)
		}
	}
	if Buy.Opposite() != Sell || Sell.Opposite() != Buy {
		t.Error("Opposite is wrong")
	}
	if got := RoundPrice(186.45000000000002); got != 186.45 {
		t.Errorf("RoundPrice = %v", got)
	}
}
