// Command simulator generates realistic order flow against a running GoTrade
// server: market makers quote around a random-walking fair value and takers
// cross the spread. Useful for demos and for driving the Grafana dashboards.
//
//	go run ./cmd/simulator -url http://localhost:8080 -rate 200 -workers 8
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

var startPrices = map[string]float64{"AAPL": 190, "MSFT": 420, "GOOG": 170, "AMZN": 185, "TSLA": 250}

type fairValue struct {
	mu sync.Mutex
	px map[string]float64
}

func (f *fairValue) step(sym string) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := f.px[sym]
	p *= 1 + rand.NormFloat64()*0.0008
	f.px[sym] = p
	return p
}

func round(p float64) float64 { return math.Round(p*100) / 100 }

func main() {
	url := flag.String("url", "http://localhost:8080", "GoTrade base URL")
	rate := flag.Int("rate", 100, "orders per second (total)")
	workers := flag.Int("workers", 4, "concurrent workers")
	duration := flag.Duration("duration", 0, "how long to run (0 = forever)")
	flag.Parse()

	var listed []string
	if err := getJSON(*url+"/api/v1/symbols", &listed); err != nil {
		log.Fatalf("cannot reach server: %v", err)
	}
	// Only simulate symbols with a known starting price; others (e.g.
	// BTCUSDT) are left to the historical replay.
	var symbols []string
	for _, s := range listed {
		if _, ok := startPrices[s]; ok {
			symbols = append(symbols, s)
		}
	}
	if len(symbols) == 0 {
		log.Fatalf("server lists none of the simulated symbols %v", startPrices)
	}
	fv := &fairValue{px: map[string]float64{}}
	for _, s := range symbols {
		p := startPrices[s]
		// Continue from the last traded price if the market already has one.
		var md struct {
			LastPrice float64 `json:"last_price"`
		}
		if getJSON(*url+"/api/v1/marketdata/"+s, &md) == nil && md.LastPrice > 0 {
			p = md.LastPrice
		}
		fv.px[s] = p
	}

	var sent, rejected, failed atomic.Int64
	client := &http.Client{Timeout: 5 * time.Second}
	interval := time.Duration(float64(time.Second) * float64(*workers) / float64(*rate))
	var deadline time.Time
	if *duration > 0 {
		deadline = time.Now().Add(*duration)
	}

	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			tick := time.NewTicker(interval)
			defer tick.Stop()
			for range tick.C {
				if !deadline.IsZero() && time.Now().After(deadline) {
					return
				}
				sym := symbols[rand.IntN(len(symbols))]
				fair := fv.step(sym)
				order := map[string]any{"symbol": sym, "quantity": (1 + rand.IntN(20)) * 10}
				side := "BUY"
				if rand.IntN(2) == 0 {
					side = "SELL"
				}
				order["side"] = side
				if rand.Float64() < 0.8 {
					// Maker: rest a limit order a few ticks away from fair value.
					order["account_id"] = fmt.Sprintf("mm-%d", w)
					order["type"] = "LIMIT"
					offset := fair * (0.0002 + rand.Float64()*0.003)
					if side == "BUY" {
						order["price"] = round(fair - offset)
					} else {
						order["price"] = round(fair + offset)
					}
				} else {
					// Taker: aggressive limit (marketable) or market order.
					order["account_id"] = fmt.Sprintf("taker-%d", rand.IntN(5))
					if rand.Float64() < 0.5 {
						order["type"] = "MARKET"
					} else {
						order["type"] = "LIMIT"
						if side == "BUY" {
							order["price"] = round(fair * 1.002)
						} else {
							order["price"] = round(fair * 0.998)
						}
					}
				}
				code, err := post(client, *url+"/api/v1/orders", order)
				switch {
				case err != nil:
					failed.Add(1)
				case code == http.StatusUnprocessableEntity:
					rejected.Add(1)
				}
				sent.Add(1)
			}
		}(w)
	}

	go func() {
		for range time.Tick(5 * time.Second) {
			log.Printf("sent=%d rejected=%d failed=%d", sent.Load(), rejected.Load(), failed.Load())
		}
	}()
	wg.Wait()
	log.Printf("done: sent=%d rejected=%d failed=%d", sent.Load(), rejected.Load(), failed.Load())
}

func post(c *http.Client, url string, body any) (int, error) {
	b, _ := json.Marshal(body)
	resp, err := c.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

func getJSON(url string, v any) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}
