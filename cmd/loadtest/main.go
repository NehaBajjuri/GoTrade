// Command loadtest measures order throughput and latency over HTTP. Each
// connection sends its next order as soon as the previous one is answered, so
// the result is the most the server sustains at that concurrency.
//
//	go run ./cmd/loadtest -conns 32 -duration 30s
//
// Orders come from accounts named load-<n>, whose risk limits it switches off.
// Run it against a throwaway server, not one whose data you want to keep.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"
)

type result struct {
	latencies []time.Duration
	statuses  map[int]int
	errors    int
}

func main() {
	url := flag.String("url", "http://localhost:8080", "GoTrade base URL")
	conns := flag.Int("conns", 32, "concurrent connections")
	duration := flag.Duration("duration", 30*time.Second, "measured time")
	warmup := flag.Duration("warmup", 3*time.Second, "time to run before measuring")
	flag.Parse()

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{MaxIdleConns: *conns, MaxIdleConnsPerHost: *conns},
	}
	// Quote around the last price if a market already trades.
	symbols := map[string]float64{"AAPL": 190, "MSFT": 420, "GOOG": 170, "AMZN": 185, "TSLA": 250}
	names := make([]string, 0, len(symbols))
	for s := range symbols {
		names = append(names, s)
	}
	slices.Sort(names)

	off := map[string]any{"max_order_qty": 0, "max_order_notional": 0, "max_position": 0, "max_open_orders": 0, "max_daily_notional": 0, "price_band_pct": 0}
	for i := range *conns {
		code, err := send(client, http.MethodPut, fmt.Sprintf("%s/api/v1/accounts/load-%d/limits", *url, i), off)
		if err != nil || code != http.StatusOK {
			log.Fatalf("cannot set limits: status %d, %v", code, err)
		}
	}

	begin := time.Now().Add(*warmup)
	end := begin.Add(*duration)
	results := make([]result, *conns)
	var wg sync.WaitGroup
	for w := range *conns {
		wg.Go(func() {
			r := result{statuses: map[int]int{}}
			for time.Now().Before(end) {
				sym := names[rand.IntN(len(names))]
				side := "BUY"
				if rand.IntN(2) == 0 {
					side = "SELL"
				}
				// Both sides use the same 11-tick range, so about half of the
				// orders trade at once and the rest wait on the book.
				price := math.Round((symbols[sym]+float64(rand.IntN(11)-5)/100)*100) / 100
				start := time.Now()
				code, err := send(client, http.MethodPost, *url+"/api/v1/orders", map[string]any{
					"account_id": fmt.Sprintf("load-%d", w), "symbol": sym, "side": side, "type": "LIMIT",
					"price": price, "quantity": 1 + rand.IntN(100),
				})
				took := time.Since(start)
				if start.Before(begin) {
					continue
				}
				if err != nil {
					r.errors++
					continue
				}
				r.statuses[code]++
				r.latencies = append(r.latencies, took)
			}
			results[w] = r
		})
	}
	wg.Wait()

	var all []time.Duration
	statuses, failed := map[int]int{}, 0
	for _, r := range results {
		all = append(all, r.latencies...)
		failed += r.errors
		for c, n := range r.statuses {
			statuses[c] += n
		}
	}
	if len(all) == 0 {
		log.Fatalf("no successful requests (%d errors)", failed)
	}
	slices.Sort(all)
	pct := func(p float64) time.Duration {
		return all[min(len(all)-1, int(p*float64(len(all))))].Round(10 * time.Microsecond)
	}
	fmt.Printf("connections  %d\nduration     %v\norders       %d\nthroughput   %.0f orders/s\nlatency      p50 %v  p95 %v  p99 %v  max %v\nstatus codes %v, transport errors %d\n",
		*conns, *duration, len(all), float64(len(all))/duration.Seconds(), pct(.50), pct(.95), pct(.99), all[len(all)-1].Round(10*time.Microsecond), statuses, failed)
}

func send(c *http.Client, method, url string, body any) (int, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body) // lets the connection be reused
	return resp.StatusCode, err
}
