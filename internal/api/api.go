package api

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/gorilla/mux"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
)

// TradeResponse represents a trade response.
type TradeResponse struct {
	Trade *models.Trade `json:"trade"`
}

// MarketData represents market depth information.
type MarketData struct {
	Symbol   string      `json:"symbol"`
	BestBid float64     `json:"best_bid"`
	BestAsk float64     `json:"best_ask"`
	Spread  float64     `json:"spread"`
}

// HealthResponse represents health check.
type HealthResponse struct {
	Status string `json:"status"`
}

// Router defines the API routes.
var Router = mux.NewRouter()

// RegisterRoutes adds all API routes.
func RegisterRoutes(r *http.Handler) {
	Router.Handle("/api/v1/orders", getOrders)
	Router.Handle("/api/v1/orders/{id}", getOrder)
	Router.Handle("/api/v1/matches", getMatches)
	Router.Handle("/api/v1/market", getMarketData)
	Router.Handle("/health", healthCheck)

	r = Router.SetDefaultHandler(http.StripPrefix("/api/v1/", r))
}

// getOrders returns all orders.
func getOrders(w http.ResponseWriter, r *http.Request) {
	orders, err := getAllOrders()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(orders)
}

// getOrder retrieves a single order by ID.
func getOrder(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	order, err := getOrderByID(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if order == nil {
		http.Error(w, "Order not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(order)
}

// getMatches returns recent matches.
func getMatches(w http.ResponseWriter, r *http.Request) {
	matches, err := getRecentMatches()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(matches)
}

// healthCheck returns service health.
func healthCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	response := HealthResponse{Status: "healthy"}
	json.NewEncoder(w).Encode(response)
}

// getAllOrders fetches all orders.
func getAllOrders() ([]models.Order, error) {
	// In a real implementation, this would query PostgreSQL
	// For now, return empty list
	return []models.Order{}, nil
}

// getOrderByID fetches a single order by ID.
func getOrderByID(id string) (*models.Order, error) {
	// In a real implementation, this would query PostgreSQL
	return nil, nil
}

// getRecentMatches fetches recent matches.
func getRecentMatches() ([]models.Trade, error) {
	// In a real implementation, this would query PostgreSQL
	return []models.Trade{}, nil
}
