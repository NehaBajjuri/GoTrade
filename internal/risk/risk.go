// Package risk implements pre-trade risk validation and position tracking.
//
// Every order is checked against its account's limits before it reaches the
// matching engine. Accepted orders reserve exposure (open buy/sell quantity)
// so that concurrent orders cannot jointly breach a position limit; the
// reservation is released as the order fills or is cancelled.
package risk

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/models"
)

// Limits are the per-account risk limits. A zero value disables that check.
type Limits struct {
	MaxOrderQty      int64   `json:"max_order_qty"`
	MaxOrderNotional float64 `json:"max_order_notional"`
	MaxPosition      int64   `json:"max_position"`
	MaxOpenOrders    int     `json:"max_open_orders"`
	MaxDailyNotional float64 `json:"max_daily_notional"`
	PriceBandPct     float64 `json:"price_band_pct"`
	TradingEnabled   bool    `json:"trading_enabled"`
}

// Rejection codes, also used as metric labels.
const (
	CodeTradingDisabled = "TRADING_DISABLED"
	CodeMaxOrderQty     = "MAX_ORDER_QTY"
	CodeMaxNotional     = "MAX_ORDER_NOTIONAL"
	CodeMaxPosition     = "MAX_POSITION"
	CodeMaxOpenOrders   = "MAX_OPEN_ORDERS"
	CodeDailyNotional   = "MAX_DAILY_NOTIONAL"
	CodePriceBand       = "PRICE_BAND"
)

// Error is a pre-trade risk rejection.
type Error struct {
	Code   string
	Detail string
}

func (e *Error) Error() string { return e.Code + ": " + e.Detail }

func reject(code, format string, a ...any) *Error {
	return &Error{Code: code, Detail: fmt.Sprintf(format, a...)}
}

// Position is an account's state in one symbol.
type Position struct {
	Symbol      string  `json:"symbol"`
	Net         int64   `json:"net"`
	OpenBuy     int64   `json:"open_buy"`
	OpenSell    int64   `json:"open_sell"`
	AvgCost     float64 `json:"avg_cost"`
	RealizedPnL float64 `json:"realized_pnl"`
}

// AccountView is a read-only snapshot of an account.
type AccountView struct {
	AccountID     string     `json:"account_id"`
	Limits        Limits     `json:"limits"`
	OpenOrders    int        `json:"open_orders"`
	DailyNotional float64    `json:"daily_notional"`
	Positions     []Position `json:"positions"`
}

type account struct {
	limits        Limits
	positions     map[string]*Position
	openOrders    int
	dailyNotional float64
	day           string
}

type Manager struct {
	mu       sync.Mutex
	lots     map[string]float64 // symbol -> lot size (default 1)
	defaults Limits
	accounts map[string]*account
	now      func() time.Time
}

func NewManager(defaults Limits) *Manager {
	return &Manager{lots: map[string]float64{}, defaults: defaults, accounts: make(map[string]*account), now: time.Now}
}

func (m *Manager) acct(id string) *account {
	a, ok := m.accounts[id]
	if !ok {
		a = &account{limits: m.defaults, positions: make(map[string]*Position)}
		m.accounts[id] = a
	}
	if today := m.now().UTC().Format(time.DateOnly); a.day != today {
		a.day, a.dailyNotional = today, 0
	}
	return a
}

func (a *account) pos(symbol string) *Position {
	p, ok := a.positions[symbol]
	if !ok {
		p = &Position{Symbol: symbol}
		a.positions[symbol] = p
	}
	return p
}

// Reserve validates an order against its account limits and, if it passes,
// reserves its exposure. refPrice is the current reference price for the
// symbol (last trade, or best contra price), or 0 if unknown.
func (m *Manager) Reserve(o *models.Order, refPrice float64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.acct(o.AccountID)
	l := a.limits

	if !l.TradingEnabled {
		return reject(CodeTradingDisabled, "trading is disabled for account %s", o.AccountID)
	}
	if l.MaxOrderQty > 0 && o.Quantity > l.MaxOrderQty {
		return reject(CodeMaxOrderQty, "quantity %d exceeds limit %d", o.Quantity, l.MaxOrderQty)
	}

	px := o.Price
	if o.Type == models.Market {
		px = refPrice
	}
	notional := models.Notional(px, o.Quantity, m.lots[o.Symbol])
	if l.MaxOrderNotional > 0 && notional > l.MaxOrderNotional {
		return reject(CodeMaxNotional, "notional %.2f exceeds limit %.2f", notional, l.MaxOrderNotional)
	}
	if o.Type == models.Limit && l.PriceBandPct > 0 && refPrice > 0 {
		if dev := math.Abs(o.Price-refPrice) / refPrice * 100; dev > l.PriceBandPct {
			return reject(CodePriceBand, "price %.2f is %.1f%% from reference %.2f (band %.1f%%)", o.Price, dev, refPrice, l.PriceBandPct)
		}
	}
	if l.MaxOpenOrders > 0 && o.Type == models.Limit && a.openOrders >= l.MaxOpenOrders {
		return reject(CodeMaxOpenOrders, "%d open orders (limit %d)", a.openOrders, l.MaxOpenOrders)
	}
	if l.MaxDailyNotional > 0 && a.dailyNotional+notional > l.MaxDailyNotional {
		return reject(CodeDailyNotional, "daily notional %.2f + %.2f exceeds limit %.2f", a.dailyNotional, notional, l.MaxDailyNotional)
	}

	p := a.pos(o.Symbol)
	if l.MaxPosition > 0 {
		// Worst case: every open order on this side fills, plus this one.
		if o.Side == models.Buy {
			if worst := p.Net + p.OpenBuy + o.Quantity; worst > l.MaxPosition {
				return reject(CodeMaxPosition, "worst-case long %d exceeds limit %d", worst, l.MaxPosition)
			}
		} else if worst := p.Net - p.OpenSell - o.Quantity; -worst > l.MaxPosition {
			return reject(CodeMaxPosition, "worst-case short %d exceeds limit %d", -worst, l.MaxPosition)
		}
	}

	a.openOrders++
	a.dailyNotional += notional
	m.addOpen(p, o.Side, o.Quantity)
	return nil
}

// Restore re-reserves exposure for an open order loaded on startup.
func (m *Manager) Restore(o *models.Order) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.acct(o.AccountID)
	a.openOrders++
	m.addOpen(a.pos(o.Symbol), o.Side, o.RemainingQty())
}

// ApplyFill moves qty from open exposure into the account's net position.
func (m *Manager) ApplyFill(accountID, symbol string, side models.Side, qty int64, price float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.acct(accountID).pos(symbol)
	m.addOpen(p, side, -qty)

	signed := qty
	if side == models.Sell {
		signed = -qty
	}
	switch {
	case p.Net == 0 || (p.Net > 0) == (signed > 0):
		// Opening or adding: blend the average cost.
		p.AvgCost = (p.AvgCost*float64(abs(p.Net)) + price*float64(qty)) / float64(abs(p.Net)+qty)
		p.Net += signed
	default:
		// Reducing or flipping: realize P&L on the closed quantity.
		closed := min(qty, abs(p.Net))
		dir := float64(1)
		if p.Net < 0 {
			dir = -1
		}
		p.RealizedPnL += dir * models.Notional(price-p.AvgCost, closed, m.lots[symbol])
		p.Net += signed
		if p.Net == 0 {
			p.AvgCost = 0
		} else if closed < qty {
			p.AvgCost = price
		}
	}
}

// OrderDone releases any unfilled reservation once an order reaches a terminal
// state (filled or cancelled).
func (m *Manager) OrderDone(o *models.Order) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.acct(o.AccountID)
	if a.openOrders > 0 {
		a.openOrders--
	}
	m.addOpen(a.pos(o.Symbol), o.Side, -o.RemainingQty())
}

func (m *Manager) addOpen(p *Position, side models.Side, qty int64) {
	if side == models.Buy {
		p.OpenBuy = max(0, p.OpenBuy+qty)
	} else {
		p.OpenSell = max(0, p.OpenSell+qty)
	}
}

// SetPosition loads a net position (e.g. from Redis) on startup.
func (m *Manager) SetPosition(accountID, symbol string, net int64, avgCost float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.acct(accountID).pos(symbol)
	p.Net, p.AvgCost = net, avgCost
}

// SetLotSize sets how much of the asset one quantity unit of symbol is.
func (m *Manager) SetLotSize(symbol string, lot float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lots[symbol] = lot
}

// AddDailyNotional restores today's consumed notional on startup.
func (m *Manager) AddDailyNotional(accountID string, n float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acct(accountID).dailyNotional += n
}

// SetLimits replaces an account's limits.
func (m *Manager) SetLimits(accountID string, l Limits) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acct(accountID).limits = l
}

// Defaults returns the limits applied to new accounts.
func (m *Manager) Defaults() Limits { return m.defaults }

// Account returns a snapshot of an account (creating it with defaults).
func (m *Manager) Account(accountID string) AccountView {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.acct(accountID)
	v := AccountView{
		AccountID:     accountID,
		Limits:        a.limits,
		OpenOrders:    a.openOrders,
		DailyNotional: models.RoundPrice(a.dailyNotional),
		Positions:     make([]Position, 0, len(a.positions)),
	}
	for _, p := range a.positions {
		if p.Net != 0 || p.OpenBuy != 0 || p.OpenSell != 0 || p.RealizedPnL != 0 {
			// Money is kept at full precision and rounded only for display:
			// rounding per fill would erase the P&L of very small fills.
			view := *p
			view.AvgCost = models.RoundAverage(p.AvgCost)
			view.RealizedPnL = models.RoundPrice(p.RealizedPnL)
			v.Positions = append(v.Positions, view)
		}
	}
	sort.Slice(v.Positions, func(i, j int) bool { return v.Positions[i].Symbol < v.Positions[j].Symbol })
	return v
}

func abs(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}
