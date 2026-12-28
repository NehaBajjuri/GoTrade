// Command server runs the GoTrade trading platform: REST + WebSocket API,
// order management, pre-trade risk, matching, and event streaming.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/NehaBajjuri/gotrade/internal/api"
	"github.com/NehaBajjuri/gotrade/internal/config"
	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/oms"
	"github.com/NehaBajjuri/gotrade/internal/risk"
	"github.com/NehaBajjuri/gotrade/internal/storage/postgres"
	"github.com/NehaBajjuri/gotrade/internal/storage/rediscache"
	"github.com/NehaBajjuri/gotrade/internal/ws"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	riskMgr := risk.NewManager(cfg.RiskDefaults)
	checks := map[string]api.HealthCheck{}
	var cleanup []func()
	defer func() {
		for i := len(cleanup) - 1; i >= 0; i-- {
			cleanup[i]()
		}
	}()

	// --- PostgreSQL: durable orders, trades, account limits -----------------
	var store *postgres.Store
	if cfg.DatabaseURL != "" {
		var err error
		if store, err = postgres.Open(ctx, cfg.DatabaseURL); err != nil {
			return err
		}
		cleanup = append(cleanup, store.Close)
		checks["postgres"] = store.Ping
		slog.Info("postgres connected")
	}

	// --- Redis: positions, market-data cache, idempotency -------------------
	var cache *rediscache.Cache
	if cfg.RedisAddr != "" {
		var err error
		if cache, err = rediscache.Open(ctx, cfg.RedisAddr, cfg.RedisPassword); err != nil {
			return err
		}
		cleanup = append(cleanup, cache.Close)
		checks["redis"] = cache.Ping
		slog.Info("redis connected", "addr", cfg.RedisAddr)
	}

	// --- Event fan-out --------------------------------------------------------
	var hub *ws.Hub
	var svc *oms.Service
	publishers := events.Fanout{
		// The hub is created after the service; resolve it lazily.
		events.PublisherFunc(func(e events.Event) {
			if hub != nil {
				hub.Publish(e)
			}
		}),
	}
	if cache != nil {
		publishers = append(publishers, cache)
	}
	if len(cfg.KafkaBrokers) > 0 {
		topics := events.DefaultTopics(cfg.KafkaPrefix)
		if err := events.EnsureTopics(ctx, cfg.KafkaBrokers, topics, cfg.KafkaParts); err != nil {
			slog.Warn("could not create kafka topics (continuing)", "err", err)
		}
		producer := events.NewKafkaPublisher(cfg.KafkaBrokers, topics)
		cleanup = append(cleanup, func() { producer.Close() })
		publishers = append(publishers, producer)
		slog.Info("kafka producer ready", "brokers", cfg.KafkaBrokers)

		if store != nil {
			// Orders and trades reach PostgreSQL asynchronously via Kafka.
			persister := events.NewPersister(cfg.KafkaBrokers, cfg.KafkaGroup, topics, store)
			// Persist anything still waiting in Kafka before the books are
			// rebuilt from PostgreSQL, so no recent order is missed.
			n, err := persister.CatchUp(ctx)
			if err != nil {
				return err
			}
			slog.Info("kafka backlog persisted before recovery", "events", n)
			pctx, pcancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { persister.Run(pctx); close(done) }()
			cleanup = append(cleanup, func() { pcancel(); <-done; persister.Close() })
			slog.Info("kafka persister started", "group", cfg.KafkaGroup)
		}
	} else if store != nil {
		// No Kafka: write to PostgreSQL directly from a background batcher.
		writer := postgres.NewAsyncWriter(store, 65536)
		cleanup = append(cleanup, writer.Close)
		publishers = append(publishers, writer)
	}

	var idem oms.IdempotencyStore
	if cache != nil {
		idem = cache
	}
	svc = oms.New(oms.Config{
		Symbols:   cfg.Symbols,
		Risk:      riskMgr,
		Publisher: publishers,
		Idem:      idem,
		BookDepth: cfg.BookDepth,
		LotSizes:  cfg.LotSizes,
	})
	if err := recoverState(ctx, svc, riskMgr, store, cache, cfg.LotSizes); err != nil {
		return err
	}
	hub = ws.NewHub(svc.Symbols(), func(sym string) (models.BookSnapshot, error) { return svc.Book(sym, cfg.BookDepth) })

	srv := &http.Server{
		Addr: cfg.Addr,
		Handler: (&api.Server{
			OMS:    svc,
			WS:     hub,
			Limits: limitsStore(store),
			Checks: checks,
		}).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errc := make(chan error, 1)
	go func() {
		slog.Info("gotrade listening", "addr", cfg.Addr, "symbols", svc.Symbols())
		errc <- srv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		slog.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}
	return nil
}

// recoverState rebuilds the in-memory books, positions and limits after a
// restart: open orders and trades from PostgreSQL, positions from Redis
// (falling back to positions derived from the PostgreSQL trade history).
func recoverState(ctx context.Context, svc *oms.Service, riskMgr *risk.Manager, store *postgres.Store, cache *rediscache.Cache, lots map[string]float64) error {
	if store != nil {
		limits, err := store.AllLimits(ctx)
		if err != nil {
			return err
		}
		for acct, l := range limits {
			riskMgr.SetLimits(acct, l)
		}
	}

	if store == nil {
		// No durable trade history: Redis holds the net positions.
		if cache != nil {
			positions, err := cache.Positions(ctx)
			if err != nil {
				return err
			}
			for acct, bySym := range positions {
				for sym, net := range bySym {
					riskMgr.SetPosition(acct, sym, net, 0)
				}
			}
			slog.Info("positions restored from redis", "accounts", len(positions))
		}
		return nil
	}

	// Replay the trade history so positions come back with their average cost
	// and realized P&L, not just net quantity.
	n, err := store.EachTrade(ctx, func(t models.Trade) {
		riskMgr.ApplyFill(t.BuyAccountID, t.Symbol, models.Buy, t.Quantity, t.Price)
		riskMgr.ApplyFill(t.SellAccountID, t.Symbol, models.Sell, t.Quantity, t.Price)
	})
	if err != nil {
		return err
	}
	daily, err := store.DailyNotional(ctx, lots)
	if err != nil {
		return err
	}
	for acct, notional := range daily {
		riskMgr.AddDailyNotional(acct, notional)
	}
	slog.Info("positions rebuilt from trade history", "trades", n, "accounts_with_daily_notional", len(daily))

	trades, err := store.RecentTrades(ctx, 500)
	if err != nil {
		return err
	}
	svc.RestoreTrades(trades)

	seq, err := store.MaxSeq(ctx)
	if err != nil {
		return err
	}
	svc.RestoreSeq(seq)

	open, err := store.OpenOrders(ctx)
	if err != nil {
		return err
	}
	if err := svc.Restore(open); err != nil {
		return err
	}
	slog.Info("order books restored", "open_orders", len(open), "trades", len(trades))
	return nil
}

func limitsStore(s *postgres.Store) api.LimitsStore {
	if s == nil {
		return nil
	}
	return s
}
