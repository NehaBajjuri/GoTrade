package ws

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/models"
)

func dial(t *testing.T, h *Hub, query string) *websocket.Conn {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	return conn
}

func newTestHub() *Hub {
	return NewHub([]string{"AAPL", "MSFT"}, func(s string) (models.BookSnapshot, error) {
		return models.BookSnapshot{Symbol: s}, nil
	})
}

func read(t *testing.T, c *websocket.Conn) events.Event {
	t.Helper()
	var e events.Event
	if err := c.ReadJSON(&e); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestClientOnlyReceivesSubscribedSymbols(t *testing.T) {
	h := newTestHub()
	c := dial(t, h, "/ws?symbols=aapl")
	if e := read(t, c); e.Type != events.BookUpdate || e.Symbol != "AAPL" {
		t.Fatalf("want an AAPL snapshot first, got %+v", e)
	}
	h.Publish(events.Event{Type: events.TradeUpdate, Symbol: "MSFT"})
	h.Publish(events.Event{Type: events.TradeUpdate, Symbol: "AAPL"})
	if e := read(t, c); e.Symbol != "AAPL" || e.Type != events.TradeUpdate {
		t.Fatalf("received an event that was not subscribed to: %+v", e)
	}

	if err := c.WriteJSON(map[string]any{"action": "subscribe", "symbols": []string{"MSFT"}}); err != nil {
		t.Fatal(err)
	}
	if e := read(t, c); e.Type != events.BookUpdate || e.Symbol != "MSFT" {
		t.Fatalf("want an MSFT snapshot after resubscribing, got %+v", e)
	}
}

// A client that stops reading must be dropped, never slow down matching.
func TestSlowClientIsDisconnected(t *testing.T) {
	h := newTestHub()
	c := dial(t, h, "/ws")
	read(t, c)
	read(t, c)

	big := strings.Repeat("x", 32<<10)
	start := time.Now()
	for i := 0; h.ClientCount() > 0; i++ {
		if i > 200_000 {
			t.Fatal("slow client was never dropped")
		}
		h.Publish(events.Event{Type: events.TradeUpdate, Symbol: "AAPL", Data: big})
	}
	if d := time.Since(start); d > writeWait {
		t.Fatalf("publishing was blocked for %v", d)
	}
}
