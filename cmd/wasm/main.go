//go:build js && wasm

// Command wasm runs GoTrade entirely in the browser for the static demo
// (GitHub Pages). It wires the same OMS, risk checks, matching engine and REST
// handlers as cmd/server, with in-memory state instead of PostgreSQL, Redis
// and Kafka, and a built-in order-flow simulator in place of real traders.
//
// JavaScript talks to it through globalThis.gotrade:
//
//	gotrade.request(method, path, body) -> {status, body}   REST API, in process
//	gotrade.drain()                       -> JSON array      events since last call
//	gotrade.setRate(ordersPerSecond)                         simulator speed
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall/js"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/api"
	"github.com/NehaBajjuri/gotrade/internal/config"
	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/oms"
	"github.com/NehaBajjuri/gotrade/internal/risk"
)

// maxQueued bounds the event queue if the page stops draining (hidden tab).
const maxQueued = 20000

type queue struct {
	mu  sync.Mutex
	buf [][]byte
}

func (q *queue) Publish(e events.Event) {
	b, err := json.Marshal(e)
	if err != nil {
		return
	}
	q.mu.Lock()
	if len(q.buf) >= maxQueued {
		q.buf = q.buf[len(q.buf)/2:]
	}
	q.buf = append(q.buf, b)
	q.mu.Unlock()
}

func (q *queue) drain() string {
	q.mu.Lock()
	buf := q.buf
	q.buf = nil
	q.mu.Unlock()
	var sb strings.Builder
	sb.WriteByte('[')
	for i, b := range buf {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.Write(b)
	}
	sb.WriteByte(']')
	return sb.String()
}

func main() {
	cfg := config.Load()
	q := &queue{}
	riskMgr := risk.NewManager(cfg.RiskDefaults)
	svc := oms.New(oms.Config{
		Symbols:   cfg.Symbols,
		Risk:      riskMgr,
		Publisher: q,
		BookDepth: cfg.BookDepth,
		LotSizes:  cfg.LotSizes,
	})
	handler := (&api.Server{OMS: svc}).Handler()

	call := func(method, path, body string) (int, string) {
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}

	sim := newSimulator(svc, cfg.LotSizes)

	obj := js.Global().Get("Object").New()
	obj.Set("request", js.FuncOf(func(_ js.Value, args []js.Value) any {
		body := ""
		if len(args) > 2 && args[2].Type() == js.TypeString {
			body = args[2].String()
		}
		code, out := call(args[0].String(), args[1].String(), body)
		res := js.Global().Get("Object").New()
		res.Set("status", code)
		res.Set("body", out)
		return res
	}))
	obj.Set("drain", js.FuncOf(func(js.Value, []js.Value) any { return q.drain() }))
	obj.Set("setRate", js.FuncOf(func(_ js.Value, args []js.Value) any {
		if len(args) > 0 {
			sim.setRate(args[0].Float())
		}
		return nil
	}))
	js.Global().Set("gotrade", obj)

	// Seed every book so the page opens on a live market, then keep trading.
	sim.seed()
	if ready := js.Global().Get("gotradeReady"); ready.Type() == js.TypeFunction {
		ready.Invoke()
	}
	sim.run()
}

// simulator is cmd/simulator's flow model, submitting straight to the OMS:
// market makers quote around a random-walking fair value, takers cross.
type simulator struct {
	svc  *oms.Service
	lots map[string]float64

	mu   sync.Mutex
	rate float64
	fair map[string]float64
	syms []string
	// quotes holds each symbol's resting maker order IDs, oldest first.
	quotes map[string][]string
}

const makerQuotes = 60

var startPrices = map[string]float64{"AAPL": 190, "MSFT": 420, "GOOG": 170, "AMZN": 185, "TSLA": 250, "BTCUSDT": 94000}

func newSimulator(svc *oms.Service, lots map[string]float64) *simulator {
	s := &simulator{svc: svc, lots: lots, rate: 40, fair: map[string]float64{}, quotes: map[string][]string{}}
	for _, sym := range svc.Symbols() {
		if p, ok := startPrices[sym]; ok {
			s.fair[sym] = p
			s.syms = append(s.syms, sym)
		}
	}
	return s
}

func (s *simulator) setRate(r float64) {
	s.mu.Lock()
	s.rate = math.Max(0, math.Min(r, 2000))
	s.mu.Unlock()
}

func round2(p float64) float64 { return math.Round(p*100) / 100 }

// qty returns a random size in quantity units: whole shares for stocks and
// roughly 0.001-0.05 BTC for BTCUSDT.
func (s *simulator) qty(sym string) int64 {
	lot := s.lots[sym]
	if lot > 0 && lot < 1 {
		return int64((0.001 + rand.Float64()*0.049) / lot)
	}
	return int64((1 + rand.IntN(20)) * 10)
}

// submit places an order; rejections are part of the simulation. Makers keep
// at most makerQuotes resting orders per symbol, cancelling the oldest, so
// stale quotes don't pile up against the open-order limit.
func (s *simulator) submit(r oms.OrderRequest) {
	o, err := s.svc.PlaceOrder(context.Background(), r)
	if err != nil || o.Status.Terminal() || !strings.HasPrefix(r.AccountID, "mm-") {
		return
	}
	s.mu.Lock()
	ids := append(s.quotes[r.Symbol], o.ID)
	var stale []string
	if len(ids) > makerQuotes {
		stale = append(stale, ids[:len(ids)-makerQuotes]...)
		ids = append([]string(nil), ids[len(ids)-makerQuotes:]...)
	}
	s.quotes[r.Symbol] = ids
	s.mu.Unlock()
	for _, id := range stale {
		s.svc.CancelOrder(context.Background(), id) //nolint:errcheck // may have filled already
	}
}

func (s *simulator) seed() {
	for _, sym := range s.syms {
		fair := s.fair[sym]
		for i := 1; i <= 12; i++ {
			off := fair * 0.0004 * float64(i)
			s.submit(oms.OrderRequest{AccountID: fmt.Sprintf("mm-%d", i%4), Symbol: sym, Side: models.Buy, Type: models.Limit, Price: round2(fair - off), Quantity: s.qty(sym)})
			s.submit(oms.OrderRequest{AccountID: fmt.Sprintf("mm-%d", i%4), Symbol: sym, Side: models.Sell, Type: models.Limit, Price: round2(fair + off), Quantity: s.qty(sym)})
		}
		for i := 0; i < 30; i++ {
			s.step(sym)
		}
	}
}

func (s *simulator) step(sym string) {
	s.mu.Lock()
	fair := s.fair[sym] * (1 + rand.NormFloat64()*0.0008)
	s.fair[sym] = fair
	s.mu.Unlock()

	r := oms.OrderRequest{Symbol: sym, Quantity: s.qty(sym), Side: models.Buy}
	if rand.IntN(2) == 0 {
		r.Side = models.Sell
	}
	if rand.Float64() < 0.8 {
		r.AccountID = fmt.Sprintf("mm-%d", rand.IntN(4))
		r.Type = models.Limit
		off := fair * (0.0002 + rand.Float64()*0.003)
		if r.Side == models.Buy {
			r.Price = round2(fair - off)
		} else {
			r.Price = round2(fair + off)
		}
	} else {
		r.AccountID = fmt.Sprintf("taker-%d", rand.IntN(5))
		if rand.Float64() < 0.5 {
			r.Type = models.Market
		} else {
			r.Type = models.Limit
			if r.Side == models.Buy {
				r.Price = round2(fair * 1.002)
			} else {
				r.Price = round2(fair * 0.998)
			}
		}
	}
	s.submit(r)
}

func (s *simulator) run() {
	const tick = 50 * time.Millisecond
	var carry float64
	for range time.Tick(tick) {
		s.mu.Lock()
		carry += s.rate * tick.Seconds()
		s.mu.Unlock()
		for ; carry >= 1; carry-- {
			s.step(s.syms[rand.IntN(len(s.syms))])
		}
	}
}
