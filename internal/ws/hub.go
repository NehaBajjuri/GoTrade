// Package ws streams real-time market data and order updates to WebSocket
// clients.
//
// Clients connect to /ws?symbols=AAPL,MSFT (omit symbols for all) and may
// change their subscription at any time by sending
// {"action":"subscribe","symbols":["AAPL"]}. On connect and on every
// subscribe, the client receives a book snapshot for each subscribed symbol,
// then a stream of "book", "trade" and "order" events.
package ws

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/metrics"
	"github.com/NehaBajjuri/gotrade/internal/models"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 50 * time.Second
	sendBuffer = 1024
)

// SnapshotFunc returns the current book for a symbol.
type SnapshotFunc func(symbol string) (models.BookSnapshot, error)

type Hub struct {
	mu       sync.RWMutex
	clients  map[*client]struct{}
	snapshot SnapshotFunc
	symbols  []string
	upgrader websocket.Upgrader
}

type client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan []byte

	mu      sync.RWMutex
	symbols map[string]bool // nil means all symbols
	once    sync.Once
}

func NewHub(symbols []string, snapshot SnapshotFunc) *Hub {
	return &Hub{
		clients:  make(map[*client]struct{}),
		snapshot: snapshot,
		symbols:  symbols,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 4096,
			CheckOrigin:     func(*http.Request) bool { return true },
		},
	}
}

// Publish implements events.Publisher: the event is encoded once and fanned
// out to every subscribed client. Slow clients are disconnected rather than
// allowed to block the matching path.
func (h *Hub) Publish(e events.Event) {
	h.mu.RLock()
	if len(h.clients) == 0 {
		h.mu.RUnlock()
		return
	}
	h.mu.RUnlock()

	data, err := json.Marshal(e)
	if err != nil {
		return
	}
	var slow []*client
	h.mu.RLock()
	for c := range h.clients {
		if !c.subscribed(e.Symbol) {
			continue
		}
		select {
		case c.send <- data:
		default:
			metrics.WSDropped.Inc()
			slow = append(slow, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range slow {
		c.close()
	}
}

// trySend queues data for a client unless it has been closed. Sends happen
// under the hub read lock; close takes the write lock, so a send can never
// race with closing the channel.
func (h *Hub) trySend(c *client, data []byte) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if _, ok := h.clients[c]; !ok {
		return
	}
	select {
	case c.send <- data:
	default:
	}
}

// ClientCount returns the number of connected clients.
func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		slog.Debug("websocket upgrade failed", "err", err)
		return
	}
	c := &client{hub: h, conn: conn, send: make(chan []byte, sendBuffer)}
	c.setSymbols(parseSymbols(r.URL.Query().Get("symbols")))

	h.mu.Lock()
	h.clients[c] = struct{}{}
	metrics.WSClients.Set(float64(len(h.clients)))
	h.mu.Unlock()

	c.sendSnapshots()
	go c.writePump()
	go c.readPump()
}

func parseSymbols(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.ToUpper(strings.TrimSpace(p)); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func (c *client) setSymbols(syms []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(syms) == 0 {
		c.symbols = nil
		return
	}
	c.symbols = make(map[string]bool, len(syms))
	for _, s := range syms {
		c.symbols[s] = true
	}
}

func (c *client) subscribed(symbol string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.symbols == nil || c.symbols[symbol]
}

func (c *client) sendSnapshots() {
	for _, sym := range c.hub.symbols {
		if !c.subscribed(sym) {
			continue
		}
		snap, err := c.hub.snapshot(sym)
		if err != nil {
			continue
		}
		data, _ := json.Marshal(events.Event{Type: events.BookUpdate, Symbol: sym, Timestamp: snap.Timestamp, Data: snap})
		c.hub.trySend(c, data)
	}
}

func (c *client) close() {
	c.once.Do(func() {
		c.hub.mu.Lock()
		delete(c.hub.clients, c)
		metrics.WSClients.Set(float64(len(c.hub.clients)))
		c.hub.mu.Unlock()
		close(c.send)
	})
}

func (c *client) readPump() {
	defer func() {
		c.close()
		c.conn.Close()
	}()
	c.conn.SetReadLimit(4096)
	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(pongWait))
	})
	for {
		var msg struct {
			Action  string   `json:"action"`
			Symbols []string `json:"symbols"`
		}
		if err := c.conn.ReadJSON(&msg); err != nil {
			return
		}
		if msg.Action == "subscribe" {
			c.setSymbols(parseSymbols(strings.Join(msg.Symbols, ",")))
			c.sendSnapshots()
		}
	}
}

func (c *client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()
	for {
		select {
		case msg, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				c.close()
				return
			}
		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.close()
				return
			}
		}
	}
}
