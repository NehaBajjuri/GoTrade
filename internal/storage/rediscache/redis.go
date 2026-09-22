// Package rediscache keeps low-latency trading state in Redis: account
// positions, the latest market-data snapshot per symbol, and client order ID
// idempotency keys.
package rediscache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/metrics"
	"github.com/NehaBajjuri/gotrade/internal/models"
)

const (
	positionsPrefix = "gotrade:positions:" // hash: symbol -> net qty
	bookPrefix      = "gotrade:book:"      // string: JSON BookSnapshot
	coidPrefix      = "gotrade:coid:"      // string: order ID
	coidTTL         = 24 * time.Hour
)

type Cache struct {
	rdb  *redis.Client
	ch   chan events.Event
	done chan struct{}
}

// Open connects to Redis, retrying while it starts up.
func Open(ctx context.Context, addr, password string) (*Cache, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr, Password: password})
	var err error
	for attempt := 1; attempt <= 15; attempt++ {
		if err = rdb.Ping(ctx).Err(); err == nil {
			c := &Cache{rdb: rdb, ch: make(chan events.Event, 65536), done: make(chan struct{})}
			go c.run()
			return c, nil
		}
		slog.Warn("waiting for redis", "attempt", attempt, "err", err)
		time.Sleep(2 * time.Second)
	}
	rdb.Close()
	return nil, fmt.Errorf("redis: %w", err)
}

func (c *Cache) Ping(ctx context.Context) error { return c.rdb.Ping(ctx).Err() }

// Close flushes pending updates and closes the connection.
func (c *Cache) Close() {
	close(c.ch)
	<-c.done
	c.rdb.Close()
}

// Claim implements oms.IdempotencyStore with SET NX.
func (c *Cache) Claim(ctx context.Context, accountID, coid, orderID string) (string, bool, error) {
	key := coidPrefix + accountID + ":" + coid
	ok, err := c.rdb.SetNX(ctx, key, orderID, coidTTL).Result()
	if err != nil {
		return "", false, err
	}
	if ok {
		return orderID, true, nil
	}
	existing, err := c.rdb.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return orderID, true, nil
	}
	return existing, false, err
}

// Publish queues trade and book events to be applied asynchronously.
func (c *Cache) Publish(e events.Event) {
	if e.Type == events.OrderUpdate {
		return
	}
	select {
	case c.ch <- e:
	default:
		metrics.SinkErrors.WithLabelValues("redis_dropped").Inc()
	}
}

func (c *Cache) run() {
	defer close(c.done)
	for e := range c.ch {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		pipe := c.rdb.Pipeline()
		c.queue(ctx, pipe, e)
		// Coalesce whatever else is already waiting into the same round trip.
	drain:
		for i := 0; i < 512; i++ {
			select {
			case next, ok := <-c.ch:
				if !ok {
					break drain
				}
				c.queue(ctx, pipe, next)
			default:
				break drain
			}
		}
		n := pipe.Len()
		if _, err := pipe.Exec(ctx); err != nil {
			metrics.SinkErrors.WithLabelValues("redis").Inc()
			slog.Error("redis pipeline failed", "err", err)
		} else {
			metrics.SinkWrites.WithLabelValues("redis").Add(float64(n))
		}
		cancel()
	}
}

func (c *Cache) queue(ctx context.Context, pipe redis.Pipeliner, e events.Event) {
	switch d := e.Data.(type) {
	case models.Trade:
		pipe.HIncrBy(ctx, positionsPrefix+d.BuyAccountID, d.Symbol, d.Quantity)
		pipe.HIncrBy(ctx, positionsPrefix+d.SellAccountID, d.Symbol, -d.Quantity)
	case models.BookSnapshot:
		if b, err := json.Marshal(d); err == nil {
			pipe.Set(ctx, bookPrefix+d.Symbol, b, 0)
		}
	}
}

// Positions loads all cached net positions: account -> symbol -> qty.
func (c *Cache) Positions(ctx context.Context) (map[string]map[string]int64, error) {
	out := make(map[string]map[string]int64)
	iter := c.rdb.Scan(ctx, 0, positionsPrefix+"*", 200).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		vals, err := c.rdb.HGetAll(ctx, key).Result()
		if err != nil {
			return nil, err
		}
		acct := strings.TrimPrefix(key, positionsPrefix)
		for sym, v := range vals {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n == 0 {
				continue
			}
			if out[acct] == nil {
				out[acct] = make(map[string]int64)
			}
			out[acct][sym] = n
		}
	}
	return out, iter.Err()
}

// Book returns the last cached snapshot for a symbol.
func (c *Cache) Book(ctx context.Context, symbol string) (models.BookSnapshot, error) {
	var s models.BookSnapshot
	b, err := c.rdb.Get(ctx, bookPrefix+symbol).Bytes()
	if err != nil {
		return s, err
	}
	return s, json.Unmarshal(b, &s)
}
