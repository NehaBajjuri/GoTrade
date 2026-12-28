// Package api exposes the trading REST API.
//
//	POST   /api/v1/orders                 submit an order
//	GET    /api/v1/orders                 list orders (?account_id=&symbol=&status=open&limit=)
//	GET    /api/v1/orders/{id}            get one order
//	DELETE /api/v1/orders/{id}            cancel an order
//	GET    /api/v1/trades/{symbol}        recent trades (?limit=)
//	GET    /api/v1/marketdata/{symbol}    level-2 book + stats (?depth=)
//	GET    /api/v1/symbols                tradable symbols
//	GET    /api/v1/instruments            symbols with lot sizes
//	GET    /api/v1/accounts/{id}          risk limits, positions and exposure
//	PUT    /api/v1/accounts/{id}/limits   replace an account's risk limits
//	GET    /ws                            WebSocket market data stream
//	GET    /health, /metrics
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/metrics"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/oms"
	"github.com/NehaBajjuri/gotrade/internal/risk"
)

// LimitsStore persists account limits (PostgreSQL); optional.
type LimitsStore interface {
	SaveLimits(ctx context.Context, accountID string, l risk.Limits) error
}

// HealthCheck reports the health of a dependency.
type HealthCheck func(ctx context.Context) error

type Server struct {
	OMS    *oms.Service
	WS     http.Handler
	Limits LimitsStore
	Checks map[string]HealthCheck
}

// Handler returns the full HTTP handler with middleware applied.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/orders", s.placeOrder)
	mux.HandleFunc("GET /api/v1/orders", s.listOrders)
	mux.HandleFunc("GET /api/v1/orders/{id}", s.getOrder)
	mux.HandleFunc("DELETE /api/v1/orders/{id}", s.cancelOrder)
	mux.HandleFunc("GET /api/v1/trades/{symbol}", s.trades)
	mux.HandleFunc("GET /api/v1/marketdata/{symbol}", s.marketData)
	mux.HandleFunc("GET /api/v1/symbols", s.listSymbols)
	mux.HandleFunc("GET /api/v1/instruments", s.listInstruments)
	mux.HandleFunc("GET /api/v1/accounts/{id}", s.account)
	mux.HandleFunc("PUT /api/v1/accounts/{id}/limits", s.setLimits)
	mux.HandleFunc("GET /health", s.health)
	mux.Handle("GET /metrics", metrics.Handler())

	api := cors(recoverer(metrics.Instrument(mux)))

	// The WebSocket endpoint is mounted outside the instrumentation wrapper so
	// the upgrader gets the raw, hijackable ResponseWriter.
	root := http.NewServeMux()
	if s.WS != nil {
		root.Handle("GET /ws", s.WS)
	}
	root.Handle("/", api)
	return root
}

type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code,omitempty"`
	Order any    `json:"order,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error, code string) {
	writeJSON(w, status, errorBody{Error: err.Error(), Code: code})
}

func (s *Server) placeOrder(w http.ResponseWriter, r *http.Request) {
	var req oms.OrderRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid JSON body: "+err.Error()), "BAD_REQUEST")
		return
	}
	order, err := s.OMS.PlaceOrder(r.Context(), req)
	var ve *oms.ValidationError
	var re *risk.Error
	switch {
	case err == nil:
		writeJSON(w, http.StatusCreated, order)
	case errors.As(err, &ve):
		writeError(w, http.StatusBadRequest, err, "INVALID_ORDER")
	case errors.Is(err, oms.ErrUnknownSymbol):
		writeError(w, http.StatusBadRequest, err, "UNKNOWN_SYMBOL")
	case errors.Is(err, oms.ErrDuplicate):
		writeJSON(w, http.StatusConflict, errorBody{Error: err.Error(), Code: "DUPLICATE", Order: order})
	case errors.As(err, &re):
		writeJSON(w, http.StatusUnprocessableEntity, errorBody{Error: re.Detail, Code: re.Code, Order: order})
	default:
		slog.Error("place order failed", "err", err)
		writeError(w, http.StatusInternalServerError, err, "INTERNAL")
	}
}

func (s *Server) listOrders(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	writeJSON(w, http.StatusOK, s.OMS.ListOrders(oms.OrderFilter{
		AccountID: q.Get("account_id"),
		Symbol:    q.Get("symbol"),
		OpenOnly:  q.Get("status") == "open",
		Limit:     limit,
	}))
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	o, ok := s.OMS.GetOrder(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, oms.ErrNotFound, "NOT_FOUND")
		return
	}
	writeJSON(w, http.StatusOK, o)
}

func (s *Server) cancelOrder(w http.ResponseWriter, r *http.Request) {
	o, err := s.OMS.CancelOrder(r.Context(), r.PathValue("id"))
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, o)
	case errors.Is(err, oms.ErrNotFound):
		writeError(w, http.StatusNotFound, err, "NOT_FOUND")
	case errors.Is(err, oms.ErrNotCancelable):
		writeJSON(w, http.StatusConflict, errorBody{Error: err.Error(), Code: "NOT_CANCELABLE", Order: o})
	default:
		writeError(w, http.StatusInternalServerError, err, "INTERNAL")
	}
}

func (s *Server) trades(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 50
	}
	trades, err := s.OMS.RecentTrades(r.PathValue("symbol"), limit)
	if err != nil {
		writeError(w, http.StatusNotFound, err, "UNKNOWN_SYMBOL")
		return
	}
	writeJSON(w, http.StatusOK, trades)
}

func (s *Server) marketData(w http.ResponseWriter, r *http.Request) {
	depth, _ := strconv.Atoi(r.URL.Query().Get("depth"))
	snap, err := s.OMS.Book(r.PathValue("symbol"), min(depth, 100))
	if err != nil {
		writeError(w, http.StatusNotFound, err, "UNKNOWN_SYMBOL")
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) listSymbols(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.OMS.Symbols())
}

func (s *Server) listInstruments(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.OMS.Instruments())
}

func (s *Server) account(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.OMS.Risk().Account(r.PathValue("id")))
}

func (s *Server) setLimits(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !models.ValidID(id) {
		writeError(w, http.StatusBadRequest, errors.New("invalid account id"), "BAD_REQUEST")
		return
	}
	l := s.OMS.Risk().Account(id).Limits // start from current so partial bodies work
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<14)).Decode(&l); err != nil {
		writeError(w, http.StatusBadRequest, err, "BAD_REQUEST")
		return
	}
	if s.Limits != nil {
		if err := s.Limits.SaveLimits(r.Context(), id, l); err != nil {
			writeError(w, http.StatusInternalServerError, err, "INTERNAL")
			return
		}
	}
	s.OMS.Risk().SetLimits(id, l)
	writeJSON(w, http.StatusOK, s.OMS.Risk().Account(id))
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	status, code := "ok", http.StatusOK
	components := map[string]string{"matching_engine": "ok"}
	for name, check := range s.Checks {
		if err := check(ctx); err != nil {
			components[name] = err.Error()
			status, code = "degraded", http.StatusServiceUnavailable
		} else {
			components[name] = "ok"
		}
	}
	writeJSON(w, code, map[string]any{"status": status, "components": components})
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		h.Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				slog.Error("panic in handler", "path", r.URL.Path, "panic", v)
				writeJSON(w, http.StatusInternalServerError, errorBody{Error: "internal error", Code: "INTERNAL"})
			}
		}()
		next.ServeHTTP(w, r)
	})
}
