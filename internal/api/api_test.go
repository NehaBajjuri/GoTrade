package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/oms"
	"github.com/NehaBajjuri/gotrade/internal/risk"
	"github.com/NehaBajjuri/gotrade/internal/ws"
)

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	var hub *ws.Hub
	svc := oms.New(oms.Config{
		Symbols: []string{"AAPL"},
		Risk:    risk.NewManager(risk.Limits{MaxOrderQty: 1000, TradingEnabled: true}),
		Publisher: events.PublisherFunc(func(e events.Event) {
			if hub != nil {
				hub.Publish(e)
			}
		}),
	})
	hub = ws.NewHub(svc.Symbols(), func(s string) (models.BookSnapshot, error) { return svc.Book(s, 10) })
	srv := httptest.NewServer((&Server{OMS: svc, WS: hub}).Handler())
	t.Cleanup(srv.Close)
	return srv
}

func do(t *testing.T, method, url string, body any) (*http.Response, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequest(method, url, &buf)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func TestOrderFlowOverHTTP(t *testing.T) {
	srv := newTestServer(t)

	resp, sell := do(t, "POST", srv.URL+"/api/v1/orders", map[string]any{
		"account_id": "alice", "symbol": "AAPL", "side": "SELL", "type": "LIMIT", "price": 100, "quantity": 10,
	})
	if resp.StatusCode != http.StatusCreated || sell["status"] != "NEW" {
		t.Fatalf("sell: %d %v", resp.StatusCode, sell)
	}

	resp, buy := do(t, "POST", srv.URL+"/api/v1/orders", map[string]any{
		"account_id": "bob", "symbol": "AAPL", "side": "BUY", "type": "MARKET", "quantity": 4,
	})
	if resp.StatusCode != http.StatusCreated || buy["status"] != "FILLED" {
		t.Fatalf("buy: %d %v", resp.StatusCode, buy)
	}

	_, md := do(t, "GET", srv.URL+"/api/v1/marketdata/AAPL", nil)
	if md["last_price"] != 100.0 || md["best_ask"] != 100.0 {
		t.Fatalf("market data: %v", md)
	}

	resp, cancelled := do(t, "DELETE", srv.URL+"/api/v1/orders/"+sell["id"].(string), nil)
	if resp.StatusCode != http.StatusOK || cancelled["status"] != "CANCELLED" || cancelled["filled_quantity"] != 4.0 {
		t.Fatalf("cancel: %d %v", resp.StatusCode, cancelled)
	}

	resp, rej := do(t, "POST", srv.URL+"/api/v1/orders", map[string]any{
		"account_id": "bob", "symbol": "AAPL", "side": "BUY", "price": 100, "quantity": 5000,
	})
	if resp.StatusCode != http.StatusUnprocessableEntity || rej["code"] != risk.CodeMaxOrderQty {
		t.Fatalf("expected risk rejection, got %d %v", resp.StatusCode, rej)
	}

	resp, _ = do(t, "POST", srv.URL+"/api/v1/orders", map[string]any{"account_id": "x", "symbol": "AAPL", "side": "BUY", "quantity": -1, "price": 1})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", resp.StatusCode)
	}

	_, acct := do(t, "GET", srv.URL+"/api/v1/accounts/bob", nil)
	pos := acct["positions"].([]any)[0].(map[string]any)
	if pos["net"] != 4.0 {
		t.Fatalf("account: %v", acct)
	}

	resp, _ = do(t, "GET", srv.URL+"/metrics", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics: %d", resp.StatusCode)
	}
}

func TestWebSocketStreamsTrades(t *testing.T) {
	srv := newTestServer(t)
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws?symbols=AAPL", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	var first map[string]any
	if err := conn.ReadJSON(&first); err != nil || first["type"] != "book" {
		t.Fatalf("expected initial book snapshot, got %v %v", first, err)
	}

	do(t, "POST", srv.URL+"/api/v1/orders", map[string]any{"account_id": "a", "symbol": "AAPL", "side": "SELL", "price": 50, "quantity": 1})
	do(t, "POST", srv.URL+"/api/v1/orders", map[string]any{"account_id": "b", "symbol": "AAPL", "side": "BUY", "price": 50, "quantity": 1})

	for {
		var msg map[string]any
		if err := conn.ReadJSON(&msg); err != nil {
			t.Fatalf("no trade received: %v", err)
		}
		if msg["type"] == "trade" {
			if msg["data"].(map[string]any)["price"] != 50.0 {
				t.Fatalf("bad trade: %v", msg)
			}
			return
		}
	}
}
