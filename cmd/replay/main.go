// Command replay feeds a real historical trading day from Binance through a
// running GoTrade server, trade by trade.
//
// Each Binance trade has a resting (maker) side and an aggressing (taker)
// side. For every trade the replay places the maker's limit order at the real
// price, then the taker's order at that same price, so GoTrade's matching
// engine prints the same trade. Each fill is checked against the real price
// and size, and leftovers are cancelled so the book stays clean.
//
//	go run ./cmd/replay -symbol BTCUSDT -date 2026-12-08 -speed 20
//
// GoTrade quantities are integers, so 1 unit = -lot (default 0.00001 BTC,
// Binance's own step size for BTCUSDT): trade sizes are reproduced exactly.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/replay"
)

type order struct {
	ClientOrderID string  `json:"client_order_id"`
	AccountID     string  `json:"account_id"`
	Symbol        string  `json:"symbol"`
	Side          string  `json:"side"`
	Type          string  `json:"type"`
	Price         float64 `json:"price"`
	Quantity      int64   `json:"quantity"`
}

type errResp struct {
	Error string    `json:"error"`
	Code  string    `json:"code"`
	Order orderResp `json:"order"`
}

type orderResp struct {
	ID       string  `json:"id"`
	Filled   int64   `json:"filled_quantity"`
	AvgPrice float64 `json:"avg_fill_price"`
	Status   string  `json:"status"`
	Error    string  `json:"error"`
	Code     string  `json:"code"`
}

type stats struct {
	replayed, exact, mismatched, failed int64
	realNotional, realQty               float64
	gotNotional, gotQty                 float64
}

func main() {
	base := flag.String("url", "http://localhost:8080", "GoTrade base URL")
	symbol := flag.String("symbol", "BTCUSDT", "Binance spot symbol (must also be in the server's SYMBOLS)")
	date := flag.String("date", "", "UTC day to replay, YYYY-MM-DD (default: most recent published day)")
	dataDir := flag.String("data-dir", "data/binance", "where downloaded archives are cached")
	speed := flag.Float64("speed", 10, "playback speed: 1 = real time, 10 = 10x, 0 = as fast as possible")
	start := flag.String("start", "00:00", "UTC time of day to start from, HH:MM")
	limit := flag.Int64("limit", 0, "stop after this many trades (0 = whole day)")
	lot := flag.Float64("lot", 0.00001, "base-asset size of one GoTrade quantity unit")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	sym := strings.ToUpper(*symbol)
	dl := &http.Client{Timeout: 10 * time.Minute}
	api := &http.Client{Timeout: 10 * time.Second}

	if err := checkSymbol(api, *base, sym); err != nil {
		log.Fatal(err)
	}

	day, err := pickDay(ctx, dl, sym, *date)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("downloading %s (verified against Binance's SHA-256 checksum)…", replay.FileName(sym, day))
	path, err := replay.Download(ctx, dl, sym, day, *dataDir)
	if err != nil {
		log.Fatalf("download: %v", err)
	}
	r, err := replay.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	defer r.Close()

	// Replay accounts are the market itself, not traders: lift their risk
	// limits so pre-trade checks never alter the historical tape.
	for _, acct := range []string{"binance-maker", "binance-taker"} {
		if err := unlimited(api, *base, acct); err != nil {
			log.Fatalf("set limits for %s: %v", acct, err)
		}
	}

	from, err := time.Parse("15:04", *start)
	if err != nil {
		log.Fatalf("bad -start: %v", err)
	}
	startAt := day.Add(time.Duration(from.Hour())*time.Hour + time.Duration(from.Minute())*time.Minute)

	// Client order IDs make retries safe: if a POST reached the server before
	// the connection failed, the retry gets the original order back (409
	// DUPLICATE) instead of trading twice. The run prefix keeps IDs unique
	// when the same day is replayed again.
	run := strconv.FormatInt(time.Now().Unix(), 36)

	var st stats
	var firstMarket time.Time
	wallStart := time.Now()
	lastLog := time.Now()

	log.Printf("replaying %s %s from %s UTC at %gx", sym, day.Format(time.DateOnly), startAt.Format("15:04"), *speed)
	for ctx.Err() == nil {
		t, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			log.Fatalf("read: %v", err)
		}
		if t.Time.Before(startAt) {
			continue
		}
		if firstMarket.IsZero() {
			firstMarket = t.Time
			wallStart = time.Now()
		}

		// Pace to market time.
		if *speed > 0 {
			due := wallStart.Add(time.Duration(float64(t.Time.Sub(firstMarket)) / *speed))
			if wait := time.Until(due); wait > 0 {
				select {
				case <-ctx.Done():
				case <-time.After(wait):
				}
			}
		}

		units := int64(math.Round(t.Qty / *lot))
		if units <= 0 {
			continue
		}
		price := math.Round(t.Price*100) / 100
		makerSide, takerSide := "SELL", "BUY"
		if t.BuyerMaker {
			makerSide, takerSide = "BUY", "SELL"
		}

		st.replayed++
		st.realQty += float64(units)
		st.realNotional += price * float64(units)

		coid := fmt.Sprintf("bn-%s-%d", run, t.AggID)
		maker, err := place(ctx, api, *base, order{coid + "-m", "binance-maker", sym, makerSide, "LIMIT", price, units})
		if err != nil {
			st.failed++
			log.Printf("trade %d: maker order failed: %v", t.AggID, err)
			continue
		}
		taker, err := place(ctx, api, *base, order{coid + "-t", "binance-taker", sym, takerSide, "LIMIT", price, units})
		if err != nil {
			st.failed++
			log.Printf("trade %d: taker order failed: %v", t.AggID, err)
		} else {
			st.gotQty += float64(taker.Filled)
			st.gotNotional += taker.AvgPrice * float64(taker.Filled)
			if taker.Filled == units && math.Abs(taker.AvgPrice-price) < 0.005 {
				st.exact++
			} else {
				st.mismatched++
			}
			if taker.Status == "NEW" || taker.Status == "PARTIALLY_FILLED" {
				cancel(ctx, api, *base, taker.ID)
			}
		}
		// Normally already filled (409); cancels it if something else
		// (e.g. your own order at a better price) traded with the taker.
		cancel(ctx, api, *base, maker.ID)

		if time.Since(lastLog) > 5*time.Second {
			lastLog = time.Now()
			lag := time.Duration(0)
			if *speed > 0 {
				lag = time.Since(wallStart.Add(time.Duration(float64(t.Time.Sub(firstMarket)) / *speed)))
			}
			log.Printf("market %s UTC  trades=%d exact=%d mismatched=%d failed=%d  last=%.2f  behind=%s",
				t.Time.Format("15:04:05"), st.replayed, st.exact, st.mismatched, st.failed, price, lag.Round(time.Millisecond))
		}
		if *limit > 0 && st.replayed >= *limit {
			break
		}
	}

	report(st, *lot, time.Since(wallStart))
}

func report(st stats, lot float64, elapsed time.Duration) {
	vwap := func(n, q float64) float64 {
		if q == 0 {
			return 0
		}
		return n / q
	}
	fmt.Println()
	fmt.Println("Replay summary")
	fmt.Printf("  trades replayed     %d in %s (%.0f trades/s)\n", st.replayed, elapsed.Round(time.Millisecond), float64(st.replayed)/elapsed.Seconds())
	fmt.Printf("  exact price & size  %d (%.2f%%)\n", st.exact, 100*float64(st.exact)/math.Max(1, float64(st.replayed)))
	fmt.Printf("  mismatched          %d\n", st.mismatched)
	fmt.Printf("  failed requests     %d\n", st.failed)
	fmt.Printf("  volume  Binance %.5f  GoTrade %.5f\n", st.realQty*lot, st.gotQty*lot)
	fmt.Printf("  VWAP    Binance %.4f  GoTrade %.4f\n", vwap(st.realNotional, st.realQty), vwap(st.gotNotional, st.gotQty))
}

// pickDay uses -date, or walks back from yesterday to the newest published day.
func pickDay(ctx context.Context, c *http.Client, sym, date string) (time.Time, error) {
	if date != "" {
		return time.Parse(time.DateOnly, date)
	}
	today := time.Now().UTC().Truncate(24 * time.Hour)
	for back := 1; back <= 5; back++ {
		d := today.AddDate(0, 0, -back)
		if replay.Available(ctx, c, sym, d) {
			return d, nil
		}
	}
	return time.Time{}, fmt.Errorf("no published %s archive in the last 5 days; pass -date", sym)
}

func checkSymbol(c *http.Client, base, sym string) error {
	resp, err := c.Get(base + "/api/v1/symbols")
	if err != nil {
		return fmt.Errorf("cannot reach GoTrade at %s: %w", base, err)
	}
	defer resp.Body.Close()
	var syms []string
	if err := json.NewDecoder(resp.Body).Decode(&syms); err != nil {
		return err
	}
	for _, s := range syms {
		if s == sym {
			return nil
		}
	}
	return fmt.Errorf("server does not list %s; add it to the server's SYMBOLS (it has %v)", sym, syms)
}

func unlimited(c *http.Client, base, acct string) error {
	body, _ := json.Marshal(map[string]any{
		"max_order_qty": 0, "max_order_notional": 0, "max_position": 0, "max_open_orders": 0,
		"max_daily_notional": 0, "price_band_pct": 0, "trading_enabled": true,
	})
	req, _ := http.NewRequest(http.MethodPut, base+"/api/v1/accounts/"+acct+"/limits", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %s", resp.Status)
	}
	return nil
}

// retryWindow is how long the replay waits for an unreachable server (e.g. a
// restart) before giving up on one request.
const retryWindow = 2 * time.Minute

// transient reports whether a request should be retried: the server was
// unreachable or answered 5xx (including 502/503 from a proxy).
func transient(resp *http.Response, err error) bool {
	return err != nil || resp.StatusCode >= 500
}

func backoff(ctx context.Context, attempt int) {
	d := min(2*time.Second, 100*time.Millisecond<<min(attempt, 5))
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func place(ctx context.Context, c *http.Client, base string, o order) (orderResp, error) {
	b, _ := json.Marshal(o)
	deadline := time.Now().Add(retryWindow)
	for attempt := 0; ; attempt++ {
		resp, err := c.Post(base+"/api/v1/orders", "application/json", bytes.NewReader(b))
		if transient(resp, err) {
			if resp != nil {
				resp.Body.Close()
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				if err == nil {
					err = fmt.Errorf("server answered %s", resp.Status)
				}
				return orderResp{}, err
			}
			if attempt == 0 {
				log.Printf("server unavailable (%v); retrying…", errOrStatus(resp, err))
			}
			backoff(ctx, attempt)
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusCreated:
			var out orderResp
			return out, json.Unmarshal(body, &out)
		case http.StatusConflict:
			// A retry of an order the server already accepted.
			var e errResp
			if json.Unmarshal(body, &e) == nil && e.Code == "DUPLICATE" && e.Order.ID != "" {
				return e.Order, nil
			}
			fallthrough
		default:
			var e errResp
			json.Unmarshal(body, &e)
			return orderResp{}, fmt.Errorf("%s: %s %s", resp.Status, e.Code, e.Error)
		}
	}
}

func cancel(ctx context.Context, c *http.Client, base, id string) {
	deadline := time.Now().Add(retryWindow)
	for attempt := 0; ; attempt++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, base+"/api/v1/orders/"+id, nil)
		resp, err := c.Do(req)
		if resp != nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		if !transient(resp, err) || time.Now().After(deadline) || ctx.Err() != nil {
			return
		}
		backoff(ctx, attempt)
	}
}

func errOrStatus(resp *http.Response, err error) string {
	if err != nil {
		return err.Error()
	}
	return resp.Status
}
