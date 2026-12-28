// Package oms is the order management service: it validates incoming orders,
// runs pre-trade risk checks, routes orders to the per-symbol matching engine,
// tracks every order through its lifecycle, and publishes order, trade and
// market-data events.
package oms

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/ids"
	"github.com/NehaBajjuri/gotrade/internal/matching"
	"github.com/NehaBajjuri/gotrade/internal/metrics"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/orderbook"
	"github.com/NehaBajjuri/gotrade/internal/risk"
)

var (
	ErrNotFound      = errors.New("order not found")
	ErrNotCancelable = errors.New("order is not open")
	ErrUnknownSymbol = errors.New("unknown symbol")
	ErrDuplicate     = errors.New("duplicate client_order_id")
)

// ValidationError is returned for malformed order requests.
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

// IdempotencyStore deduplicates client order IDs (backed by Redis in production).
type IdempotencyStore interface {
	// Claim records coid -> orderID. If coid was already claimed it returns the
	// existing order ID and false.
	Claim(ctx context.Context, accountID, coid, orderID string) (existing string, claimed bool, err error)
}

// OrderRequest is an order as submitted by a client.
type OrderRequest struct {
	ClientOrderID string           `json:"client_order_id"`
	AccountID     string           `json:"account_id"`
	Symbol        string           `json:"symbol"`
	Side          models.Side      `json:"side"`
	Type          models.OrderType `json:"type"`
	Price         float64          `json:"price"`
	Quantity      int64            `json:"quantity"`
}

// OrderFilter narrows ListOrders.
type OrderFilter struct {
	AccountID string
	Symbol    string
	OpenOnly  bool
	Limit     int
}

const tradeHistory = 500

type market struct {
	mu     sync.Mutex
	symbol string
	lot    float64
	engine *matching.MatchingEngine
	book   *orderbook.OrderBook

	statsMu sync.RWMutex
	stats   models.BookSnapshot // last/open/high/low/volume
	trades  []models.Trade      // ring of recent trades, newest last
}

type Service struct {
	markets map[string]*market
	symbols []string
	risk    *risk.Manager
	pub     events.Publisher
	idem    IdempotencyStore
	depth   int

	orderIDs *ids.Generator
	seq      atomic.Uint64

	ordersMu sync.RWMutex
	live     map[string]*models.Order // open orders, mutated under market.mu
	views    map[string]models.Order  // latest copy of every order (read model)
}

type Config struct {
	Symbols   []string
	Risk      *risk.Manager
	Publisher events.Publisher
	Idem      IdempotencyStore
	BookDepth int
	// LotSizes maps symbol -> asset amount per quantity unit (default 1).
	LotSizes map[string]float64
}

func New(cfg Config) *Service {
	if cfg.Publisher == nil {
		cfg.Publisher = events.Fanout{}
	}
	if cfg.Idem == nil {
		cfg.Idem = NewMemoryIdempotency()
	}
	if cfg.BookDepth == 0 {
		cfg.BookDepth = 10
	}
	tradeIDs := ids.New("T")
	s := &Service{
		markets:  make(map[string]*market),
		risk:     cfg.Risk,
		pub:      cfg.Publisher,
		idem:     cfg.Idem,
		depth:    cfg.BookDepth,
		orderIDs: ids.New("O"),
		live:     make(map[string]*models.Order),
		views:    make(map[string]models.Order),
	}
	for _, sym := range cfg.Symbols {
		sym = strings.ToUpper(strings.TrimSpace(sym))
		if sym == "" || s.markets[sym] != nil {
			continue
		}
		book := orderbook.NewSymbolBook(sym)
		lot := cfg.LotSizes[sym]
		if lot <= 0 {
			lot = 1
		}
		cfg.Risk.SetLotSize(sym, lot)
		s.markets[sym] = &market{
			symbol: sym,
			lot:    lot,
			book:   book,
			engine: matching.NewMatchingEngineWithIDs(book, tradeIDs.Next),
			stats:  models.BookSnapshot{Symbol: sym},
		}
		s.symbols = append(s.symbols, sym)
	}
	sort.Strings(s.symbols)
	return s
}

func (s *Service) Symbols() []string { return s.symbols }

// Instruments lists each symbol with its lot size.
func (s *Service) Instruments() []models.Instrument {
	out := make([]models.Instrument, 0, len(s.symbols))
	for _, sym := range s.symbols {
		out = append(out, models.Instrument{Symbol: sym, LotSize: s.markets[sym].lot})
	}
	return out
}

func (s *Service) Risk() *risk.Manager { return s.risk }

func (s *Service) market(symbol string) (*market, error) {
	m, ok := s.markets[strings.ToUpper(symbol)]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownSymbol, symbol)
	}
	return m, nil
}

func validate(r *OrderRequest) error {
	r.Symbol = strings.ToUpper(strings.TrimSpace(r.Symbol))
	r.Side = models.Side(strings.ToUpper(string(r.Side)))
	r.Type = models.OrderType(strings.ToUpper(string(r.Type)))
	if r.Type == "" {
		r.Type = models.Limit
	}
	switch {
	case strings.TrimSpace(r.AccountID) == "":
		return &ValidationError{"account_id is required"}
	case !models.ValidID(r.AccountID) || !models.ValidID(r.ClientOrderID):
		return &ValidationError{fmt.Sprintf("account_id and client_order_id must be at most %d printable characters", models.MaxIDLen)}
	case !r.Side.Valid():
		return &ValidationError{"side must be BUY or SELL"}
	case !r.Type.Valid():
		return &ValidationError{"type must be LIMIT or MARKET"}
	case r.Quantity <= 0:
		return &ValidationError{"quantity must be positive"}
	case r.Type == models.Limit && r.Price <= 0:
		return &ValidationError{"limit orders require a positive price"}
	case r.Type == models.Limit && models.RoundPrice(r.Price) != r.Price && abs(models.RoundPrice(r.Price)-r.Price) > 1e-9:
		return &ValidationError{fmt.Sprintf("price must be a multiple of the %.2f tick", models.TickSize)}
	}
	if r.Type == models.Market {
		r.Price = 0
	} else {
		r.Price = models.RoundPrice(r.Price)
	}
	return nil
}

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

// PlaceOrder runs an order through validation, pre-trade risk and matching.
//
// It returns the order's state after matching. A risk rejection returns the
// REJECTED order together with a *risk.Error.
func (s *Service) PlaceOrder(ctx context.Context, req OrderRequest) (models.Order, error) {
	start := time.Now()
	if err := validate(&req); err != nil {
		// Never use an unchecked symbol as a label: clients could create
		// unlimited metric series.
		label := "unknown"
		if m, err := s.market(req.Symbol); err == nil {
			label = m.symbol
		}
		metrics.OrdersRejected.WithLabelValues(label, "INVALID").Inc()
		return models.Order{}, err
	}
	m, err := s.market(req.Symbol)
	if err != nil {
		metrics.OrdersRejected.WithLabelValues("unknown", "UNKNOWN_SYMBOL").Inc()
		return models.Order{}, err
	}
	metrics.OrdersReceived.WithLabelValues(m.symbol, string(req.Side), string(req.Type)).Inc()

	order := &models.Order{
		ID:            s.orderIDs.Next(),
		ClientOrderID: req.ClientOrderID,
		AccountID:     req.AccountID,
		Symbol:        m.symbol,
		Side:          req.Side,
		Type:          req.Type,
		Price:         req.Price,
		Quantity:      req.Quantity,
		Status:        models.New,
	}

	if req.ClientOrderID != "" {
		existing, claimed, err := s.idem.Claim(ctx, req.AccountID, req.ClientOrderID, order.ID)
		if err != nil {
			return models.Order{}, fmt.Errorf("idempotency check: %w", err)
		}
		if !claimed {
			v, _ := s.GetOrder(existing)
			return v, ErrDuplicate
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	order.Seq = s.seq.Add(1)
	order.CreatedAt = time.Now()
	order.UpdatedAt = order.CreatedAt

	if err := s.risk.Reserve(order, m.referencePrice(order.Side)); err != nil {
		order.Status = models.Rejected
		order.RejectReason = err.Error()
		code := "RISK"
		var re *risk.Error
		if errors.As(err, &re) {
			code = re.Code
		}
		metrics.OrdersRejected.WithLabelValues(m.symbol, code).Inc()
		s.recordOrder(order)
		return *order, err
	}

	s.ordersMu.Lock()
	s.live[order.ID] = order
	s.ordersMu.Unlock()
	s.recordOrder(order) // accepted: NEW

	trades := m.engine.SubmitOrder(order)

	for _, t := range trades {
		s.risk.ApplyFill(t.BuyAccountID, t.Symbol, models.Buy, t.Quantity, t.Price)
		s.risk.ApplyFill(t.SellAccountID, t.Symbol, models.Sell, t.Quantity, t.Price)
		m.recordTrade(*t)
		s.pub.Publish(events.Event{Type: events.TradeUpdate, Symbol: t.Symbol, Timestamp: t.Timestamp, Data: *t})

		makerID := t.SellOrderID
		if t.TakerSide == models.Sell {
			makerID = t.BuyOrderID
		}
		s.ordersMu.RLock()
		maker := s.live[makerID]
		s.ordersMu.RUnlock()
		if maker != nil {
			s.recordOrder(maker)
		}
	}
	if len(trades) > 0 || order.Status != models.New {
		s.recordOrder(order)
	}
	if order.Status == models.Cancelled {
		metrics.OrdersCancelled.WithLabelValues(m.symbol).Inc()
	}

	s.publishBook(m)
	metrics.OrderLatency.WithLabelValues(m.symbol).Observe(time.Since(start).Seconds())
	return *order, nil
}

// CancelOrder cancels an open order.
func (s *Service) CancelOrder(ctx context.Context, id string) (models.Order, error) {
	s.ordersMu.RLock()
	o, ok := s.live[id]
	s.ordersMu.RUnlock()
	if !ok {
		if v, found := s.GetOrder(id); found {
			return v, ErrNotCancelable
		}
		return models.Order{}, ErrNotFound
	}
	m, err := s.market(o.Symbol)
	if err != nil {
		return models.Order{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.engine.CancelOrder(id); !ok {
		// Filled between the lookup and taking the lock.
		v, _ := s.GetOrder(id)
		return v, ErrNotCancelable
	}
	metrics.OrdersCancelled.WithLabelValues(m.symbol).Inc()
	s.recordOrder(o)
	s.publishBook(m)
	return *o, nil
}

// recordOrder updates the read model, releases risk for terminal orders and
// publishes an order event. Caller must hold the order's market lock (or own
// the order exclusively).
func (s *Service) recordOrder(o *models.Order) {
	v := *o
	s.ordersMu.Lock()
	s.views[o.ID] = v
	_, wasLive := s.live[o.ID]
	if v.Status.Terminal() {
		delete(s.live, o.ID)
	}
	s.ordersMu.Unlock()

	if wasLive && v.Status.Terminal() {
		s.risk.OrderDone(o)
	}
	s.pub.Publish(events.Event{Type: events.OrderUpdate, Symbol: v.Symbol, Timestamp: v.UpdatedAt, Data: v})
}

// GetOrder returns the latest state of an order.
func (s *Service) GetOrder(id string) (models.Order, bool) {
	s.ordersMu.RLock()
	defer s.ordersMu.RUnlock()
	v, ok := s.views[id]
	return v, ok
}

// ListOrders returns orders matching the filter, newest first.
func (s *Service) ListOrders(f OrderFilter) []models.Order {
	s.ordersMu.RLock()
	out := make([]models.Order, 0)
	for _, v := range s.views {
		if f.AccountID != "" && v.AccountID != f.AccountID {
			continue
		}
		if f.Symbol != "" && v.Symbol != strings.ToUpper(f.Symbol) {
			continue
		}
		if f.OpenOnly && v.Status.Terminal() {
			continue
		}
		out = append(out, v)
	}
	s.ordersMu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Seq > out[j].Seq })
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out
}

// RecentTrades returns up to limit recent trades for a symbol, newest first.
func (s *Service) RecentTrades(symbol string, limit int) ([]models.Trade, error) {
	m, err := s.market(symbol)
	if err != nil {
		return nil, err
	}
	m.statsMu.RLock()
	defer m.statsMu.RUnlock()
	n := len(m.trades)
	if limit <= 0 || limit > n {
		limit = n
	}
	out := make([]models.Trade, 0, limit)
	for i := n - 1; i >= n-limit; i-- {
		out = append(out, m.trades[i])
	}
	return out, nil
}

// Book returns a level-2 snapshot of a symbol.
func (s *Service) Book(symbol string, depth int) (models.BookSnapshot, error) {
	m, err := s.market(symbol)
	if err != nil {
		return models.BookSnapshot{}, err
	}
	if depth <= 0 {
		depth = s.depth
	}
	return m.snapshot(depth), nil
}

func (s *Service) publishBook(m *market) {
	snap := m.snapshot(s.depth)
	bids, asks := m.book.Len()
	metrics.BookDepth.WithLabelValues(m.symbol, "bid").Set(float64(bids))
	metrics.BookDepth.WithLabelValues(m.symbol, "ask").Set(float64(asks))
	metrics.Spread.WithLabelValues(m.symbol).Set(snap.Spread)
	s.pub.Publish(events.Event{Type: events.BookUpdate, Symbol: m.symbol, Timestamp: snap.Timestamp, Data: snap})
}

// RestoreSeq continues order sequence numbers after n, the highest one used
// before a restart (by any order, open or closed).
func (s *Service) RestoreSeq(n uint64) {
	if n > s.seq.Load() {
		s.seq.Store(n)
	}
}

// Restore rebuilds state from persisted open orders (sorted by Seq) on startup.
func (s *Service) Restore(orders []models.Order) error {
	sort.Slice(orders, func(i, j int) bool { return orders[i].Seq < orders[j].Seq })
	for i := range orders {
		o := orders[i]
		if o.Status.Terminal() || o.Type != models.Limit {
			continue
		}
		m, err := s.market(o.Symbol)
		if err != nil {
			return err
		}
		order := &o
		m.mu.Lock()
		m.engine.RestoreOrder(order)
		m.mu.Unlock()
		s.risk.Restore(order)
		s.ordersMu.Lock()
		s.live[order.ID] = order
		s.views[order.ID] = o
		s.ordersMu.Unlock()
		s.RestoreSeq(o.Seq)
	}
	return nil
}

// RestoreTrades seeds market statistics and the trade tape (oldest first).
func (s *Service) RestoreTrades(trades []models.Trade) {
	for _, t := range trades {
		if m, err := s.market(t.Symbol); err == nil {
			m.recordTrade(t)
		}
	}
}

// referencePrice is the price used for risk checks: last trade, else the best
// price on the contra side, else 0. Caller holds m.mu.
func (m *market) referencePrice(side models.Side) float64 {
	m.statsMu.RLock()
	last := m.stats.LastPrice
	m.statsMu.RUnlock()
	if last > 0 {
		return last
	}
	if side == models.Buy {
		return m.book.GetBestAsk()
	}
	return m.book.GetBestBid()
}

func (m *market) recordTrade(t models.Trade) {
	m.statsMu.Lock()
	defer m.statsMu.Unlock()
	st := &m.stats
	if st.Open == 0 {
		st.Open, st.High, st.Low = t.Price, t.Price, t.Price
	}
	st.LastPrice = t.Price
	st.High = max(st.High, t.Price)
	st.Low = min(st.Low, t.Price)
	st.Volume += t.Quantity
	st.TradeCount++

	if len(m.trades) == tradeHistory {
		copy(m.trades, m.trades[1:])
		m.trades = m.trades[:tradeHistory-1]
	}
	m.trades = append(m.trades, t)

	metrics.Trades.WithLabelValues(t.Symbol).Inc()
	metrics.TradedVolume.WithLabelValues(t.Symbol).Add(float64(t.Quantity))
	metrics.TradedNotional.WithLabelValues(t.Symbol).Add(models.Notional(t.Price, t.Quantity, m.lot))
	metrics.LastPrice.WithLabelValues(t.Symbol).Set(t.Price)
}

func (m *market) snapshot(depth int) models.BookSnapshot {
	m.statsMu.RLock()
	snap := m.stats
	m.statsMu.RUnlock()
	snap.Bids, snap.Asks = m.book.Levels(depth)
	snap.BestBid, snap.BestAsk, snap.Spread = 0, 0, 0
	if len(snap.Bids) > 0 {
		snap.BestBid = snap.Bids[0].Price
	}
	if len(snap.Asks) > 0 {
		snap.BestAsk = snap.Asks[0].Price
	}
	if snap.BestBid > 0 && snap.BestAsk > 0 {
		snap.Spread = models.RoundPrice(snap.BestAsk - snap.BestBid)
	}
	snap.Timestamp = time.Now()
	return snap
}

// MemoryIdempotency is an in-process IdempotencyStore.
type MemoryIdempotency struct {
	mu   sync.Mutex
	seen map[string]string
}

func NewMemoryIdempotency() *MemoryIdempotency {
	return &MemoryIdempotency{seen: make(map[string]string)}
}

func (m *MemoryIdempotency) Claim(_ context.Context, accountID, coid, orderID string) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := accountID + "/" + coid
	if existing, ok := m.seen[key]; ok {
		return existing, false, nil
	}
	m.seen[key] = orderID
	return orderID, true, nil
}
