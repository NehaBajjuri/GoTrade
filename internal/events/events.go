// Package events defines the order, trade and market-data events emitted by
// the order management service and the publishers that distribute them
// (WebSocket clients, Kafka, Redis, PostgreSQL).
package events

import (
	"encoding/json"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/models"
)

type Type string

const (
	OrderUpdate Type = "order"
	TradeUpdate Type = "trade"
	BookUpdate  Type = "book"
)

// Event is a single update. Data is a models.Order, models.Trade or
// models.BookSnapshot depending on Type.
type Event struct {
	Type      Type      `json:"type"`
	Symbol    string    `json:"symbol"`
	Timestamp time.Time `json:"timestamp"`
	Data      any       `json:"data"`
}

// Publisher receives events. Implementations must not block the caller for
// long: events are published from the matching hot path.
type Publisher interface {
	Publish(Event)
}

// Fanout publishes each event to every publisher in order.
type Fanout []Publisher

func (f Fanout) Publish(e Event) {
	for _, p := range f {
		p.Publish(e)
	}
}

// PublisherFunc adapts a function to the Publisher interface.
type PublisherFunc func(Event)

func (fn PublisherFunc) Publish(e Event) { fn(e) }

// Decode parses a JSON-encoded event back into its typed form.
func Decode(b []byte) (Event, error) {
	var raw struct {
		Type      Type            `json:"type"`
		Symbol    string          `json:"symbol"`
		Timestamp time.Time       `json:"timestamp"`
		Data      json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return Event{}, err
	}
	e := Event{Type: raw.Type, Symbol: raw.Symbol, Timestamp: raw.Timestamp}
	var err error
	switch raw.Type {
	case OrderUpdate:
		var o models.Order
		err = json.Unmarshal(raw.Data, &o)
		e.Data = o
	case TradeUpdate:
		var t models.Trade
		err = json.Unmarshal(raw.Data, &t)
		e.Data = t
	case BookUpdate:
		var s models.BookSnapshot
		err = json.Unmarshal(raw.Data, &s)
		e.Data = s
	}
	return e, err
}
