package ws

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
	"github.com/gorilla/websocket"
)

// Hub maintains a set of active clients and broadcasts messages.
type Hub struct {
	clients    map[*websocket.Conn]bool
	broadcast chan interface{}
	book       *orderbook.OrderBook
}

// NewHub creates a new WebSocket hub.
func NewHub(book *orderbook.OrderBook) *Hub {
	return &Hub{
		clients:    make(map[*websocket.Conn]bool),
		broadcast:  make(chan interface{}, 256),
		book:       book,
	}
}

// ServeHTTP handles WebSocket connections.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	h.clients[conn] = true
	defer func() {
		delete(h.clients, conn)
		conn.Close()
	}()

	go h.readPump(conn)
	go h.writePump(conn)
	go h.broadcastPump()
}

// readPump reads messages from the client.
func (h *Hub) readPump(conn *websocket.Conn) {
	defer func() {
		h.clients[conn] = false
		conn.Close()
	}()
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

// writePump writes messages to the client.
func (h *Hub) writePump(conn *websocket.Conn) {
	ticker := time.NewTicker(2 * time.Second)
	defer func() {
		ticker.Stop()
		conn.Close()
	}()

	for {
		select {
		case message := <-h.broadcast:
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteJSON(message); err != nil {
				return
			}
		case <-ticker.C:
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			snapshot := models.OrderBookSnapshot{
				Symbol:   "AAPL",
				BestBid:  h.book.GetBestBid(),
				BestAsk:  h.book.GetBestAsk(),
				Spread:   h.book.GetSpread(),
				BuyOrders:  h.book.GetBuyOrders(),
				SellOrders: h.book.GetSellOrders(),
			}
			if err := conn.WriteJSON(snapshot); err != nil {
				return
			}
		}
	}
}

// broadcastPump broadcasts updates to all clients.
func (h *Hub) broadcastPump() {
	for message := range h.broadcast {
		for conn := range h.clients {
			select {
			case h.broadcast <- message:
				_ = conn
			default:
			}
		}
	}
}

// Publish broadcasts an update to all clients.
func (h *Hub) Publish(update interface{}) {
	select {
	case h.broadcast <- update:
	default:
	}
}

// BroadcastSnapshot sends a market data snapshot to all clients.
func (h *Hub) BroadcastSnapshot() {
	snapshot := models.OrderBookSnapshot{
		Symbol:   "AAPL",
		BestBid:  h.book.GetBestBid(),
		BestAsk:  h.book.GetBestAsk(),
		Spread:   h.book.GetSpread(),
		BuyOrders:  h.book.GetBuyOrders(),
		SellOrders: h.book.GetSellOrders(),
	}
	json.NewEncoder(h.broadcast, json.Marshal(snapshot)) // placeholder
}
