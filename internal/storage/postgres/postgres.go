// Package postgres persists orders, trades and account limits to PostgreSQL.
package postgres

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/NehaBajjuri/gotrade/internal/events"
	"github.com/NehaBajjuri/gotrade/internal/metrics"
	"github.com/NehaBajjuri/gotrade/internal/models"
	"github.com/NehaBajjuri/gotrade/internal/risk"
)

//go:embed schema.sql
var schema string

type Store struct {
	pool *pgxpool.Pool
}

// Open connects to PostgreSQL (retrying while it starts up) and applies the schema.
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	for attempt := 1; ; attempt++ {
		if err = pool.Ping(ctx); err == nil {
			break
		}
		if attempt == 15 {
			pool.Close()
			return nil, fmt.Errorf("postgres ping: %w", err)
		}
		slog.Warn("waiting for postgres", "attempt", attempt, "err", err)
		time.Sleep(2 * time.Second)
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres schema: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

const upsertOrder = `
INSERT INTO orders (id, client_order_id, account_id, symbol, side, type, price, quantity,
                    filled_quantity, avg_fill_price, status, reject_reason, seq, created_at, updated_at)
VALUES ($1, NULLIF($2, ''), $3, $4, $5, $6, $7, $8, $9, $10, $11, NULLIF($12, ''), $13, $14, $15)
ON CONFLICT (id) DO UPDATE SET
    filled_quantity = EXCLUDED.filled_quantity,
    avg_fill_price  = EXCLUDED.avg_fill_price,
    status          = EXCLUDED.status,
    updated_at      = EXCLUDED.updated_at
WHERE orders.filled_quantity <= EXCLUDED.filled_quantity
  AND orders.status NOT IN ('FILLED', 'CANCELLED', 'REJECTED')`

const insertTrade = `
INSERT INTO trades (id, symbol, price, quantity, buy_order_id, sell_order_id,
                    buy_account_id, sell_account_id, taker_side, executed_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (id) DO NOTHING`

// WriteBatch persists a batch of order and trade events in one transaction.
// Writes are idempotent, so replaying events (e.g. from Kafka) is safe.
//
// An event PostgreSQL can never accept would fail the batch on every retry and
// stall persistence for good. In that case the events are written one by one
// and only the bad ones are skipped, with an error log and a metric.
func (s *Store) WriteBatch(ctx context.Context, evs []events.Event) error {
	evs = latestOnly(evs)
	err := s.writeTx(ctx, evs)
	if !isBadData(err) {
		return err
	}
	for _, e := range evs {
		if err := s.writeTx(ctx, []events.Event{e}); isBadData(err) {
			metrics.SinkErrors.WithLabelValues("postgres_rejected").Inc()
			slog.Error("skipping event postgres cannot store", "type", e.Type, "symbol", e.Symbol, "err", err)
		} else if err != nil {
			return err
		}
	}
	return nil
}

// latestOnly drops order events superseded by a later one in the same batch.
// An order often passes through several states within milliseconds, and only
// the last needs a write. Like the upsert, it never moves an order backwards.
func latestOnly(evs []events.Event) []events.Event {
	out := make([]events.Event, 0, len(evs))
	at := make(map[string]int, len(evs))
	for _, e := range evs {
		o, ok := e.Data.(models.Order)
		if !ok {
			out = append(out, e)
			continue
		}
		i, seen := at[o.ID]
		if !seen {
			at[o.ID] = len(out)
			out = append(out, e)
			continue
		}
		if prev := out[i].Data.(models.Order); !prev.Status.Terminal() && prev.FilledQty <= o.FilledQty {
			out[i] = e
		}
	}
	return out
}

// isBadData reports whether err is caused by the data itself (SQLSTATE class
// 22, data exception, or 23, constraint violation), so retrying cannot help.
func isBadData(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && (strings.HasPrefix(pg.Code, "22") || strings.HasPrefix(pg.Code, "23"))
}

func (s *Store) writeTx(ctx context.Context, evs []events.Event) error {
	b := &pgx.Batch{}
	for _, e := range evs {
		switch d := e.Data.(type) {
		case models.Order:
			b.Queue(upsertOrder, d.ID, d.ClientOrderID, d.AccountID, d.Symbol, d.Side, d.Type, d.Price,
				d.Quantity, d.FilledQty, d.AvgFillPrice, d.Status, d.RejectReason, int64(d.Seq), d.CreatedAt, d.UpdatedAt)
		case models.Trade:
			b.Queue(insertTrade, d.ID, d.Symbol, d.Price, d.Quantity, d.BuyOrderID, d.SellOrderID,
				d.BuyAccountID, d.SellAccountID, d.TakerSide, d.Timestamp)
		}
	}
	if b.Len() == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// OpenOrders loads all resting orders, oldest first, to rebuild the books.
func (s *Store) OpenOrders(ctx context.Context) ([]models.Order, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, COALESCE(client_order_id, ''), account_id, symbol, side, type, price::float8, quantity,
		       filled_quantity, avg_fill_price::float8, status, seq, created_at, updated_at
		FROM orders WHERE status IN ('NEW', 'PARTIALLY_FILLED') ORDER BY seq`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (models.Order, error) {
		var o models.Order
		var seq int64
		err := r.Scan(&o.ID, &o.ClientOrderID, &o.AccountID, &o.Symbol, &o.Side, &o.Type, &o.Price, &o.Quantity,
			&o.FilledQty, &o.AvgFillPrice, &o.Status, &seq, &o.CreatedAt, &o.UpdatedAt)
		o.Seq = uint64(seq)
		return o, err
	})
}

// MaxSeq returns the highest order sequence number persisted.
func (s *Store) MaxSeq(ctx context.Context) (uint64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT COALESCE(MAX(seq), 0) FROM orders`).Scan(&n)
	return uint64(n), err
}

// RecentTrades loads up to limit most recent trades per symbol, oldest first.
//
// Trades from one order share a timestamp, and IDs end in a counter, so ties
// are broken by ID length first: T-9 sorts before T-10.
func (s *Store) RecentTrades(ctx context.Context, limit int) ([]models.Trade, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, symbol, price::float8, quantity, buy_order_id, sell_order_id,
		       buy_account_id, sell_account_id, taker_side, executed_at
		FROM (
		    SELECT *, row_number() OVER (PARTITION BY symbol ORDER BY executed_at DESC, length(id) DESC, id DESC) AS rn
		    FROM trades
		) t WHERE rn <= $1 ORDER BY executed_at, length(id), id`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (models.Trade, error) {
		var t models.Trade
		err := r.Scan(&t.ID, &t.Symbol, &t.Price, &t.Quantity, &t.BuyOrderID, &t.SellOrderID,
			&t.BuyAccountID, &t.SellAccountID, &t.TakerSide, &t.Timestamp)
		return t, err
	})
}

// EachTrade streams the full trade history in execution order. Replaying it
// through the risk manager rebuilds positions, average cost and realized P&L.
func (s *Store) EachTrade(ctx context.Context, fn func(models.Trade)) (int, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, symbol, price::float8, quantity, buy_order_id, sell_order_id,
		       buy_account_id, sell_account_id, taker_side, executed_at
		FROM trades ORDER BY executed_at, length(id), id`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var t models.Trade
		if err := rows.Scan(&t.ID, &t.Symbol, &t.Price, &t.Quantity, &t.BuyOrderID, &t.SellOrderID,
			&t.BuyAccountID, &t.SellAccountID, &t.TakerSide, &t.Timestamp); err != nil {
			return n, err
		}
		fn(t)
		n++
	}
	return n, rows.Err()
}

// DailyNotional sums today's (UTC) accepted order notional per account, the
// figure the daily-notional risk limit is measured against. Market orders are
// valued at their average fill price.
func (s *Store) DailyNotional(ctx context.Context, lots map[string]float64) (map[string]float64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT account_id, symbol, SUM(CASE WHEN type = 'MARKET' THEN avg_fill_price ELSE price END * quantity)::float8
		FROM orders
		WHERE status <> 'REJECTED' AND created_at >= date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
		GROUP BY account_id, symbol`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]float64)
	for rows.Next() {
		var acct, sym string
		var n float64
		if err := rows.Scan(&acct, &sym, &n); err != nil {
			return nil, err
		}
		lot := lots[sym]
		if lot <= 0 {
			lot = 1
		}
		out[acct] += n * lot
	}
	return out, rows.Err()
}

// SaveLimits upserts an account's risk limits.
func (s *Store) SaveLimits(ctx context.Context, accountID string, l risk.Limits) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO account_limits (account_id, max_order_qty, max_order_notional, max_position,
		    max_open_orders, max_daily_notional, price_band_pct, trading_enabled, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
		ON CONFLICT (account_id) DO UPDATE SET
		    max_order_qty = EXCLUDED.max_order_qty, max_order_notional = EXCLUDED.max_order_notional,
		    max_position = EXCLUDED.max_position, max_open_orders = EXCLUDED.max_open_orders,
		    max_daily_notional = EXCLUDED.max_daily_notional, price_band_pct = EXCLUDED.price_band_pct,
		    trading_enabled = EXCLUDED.trading_enabled, updated_at = now()`,
		accountID, l.MaxOrderQty, l.MaxOrderNotional, l.MaxPosition, l.MaxOpenOrders,
		l.MaxDailyNotional, l.PriceBandPct, l.TradingEnabled)
	return err
}

// AllLimits loads every account's stored limits.
func (s *Store) AllLimits(ctx context.Context) (map[string]risk.Limits, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT account_id, max_order_qty, max_order_notional::float8, max_position, max_open_orders,
		       max_daily_notional::float8, price_band_pct::float8, trading_enabled
		FROM account_limits`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]risk.Limits)
	for rows.Next() {
		var id string
		var l risk.Limits
		if err := rows.Scan(&id, &l.MaxOrderQty, &l.MaxOrderNotional, &l.MaxPosition, &l.MaxOpenOrders,
			&l.MaxDailyNotional, &l.PriceBandPct, &l.TradingEnabled); err != nil {
			return nil, err
		}
		out[id] = l
	}
	return out, rows.Err()
}

// AsyncWriter is an events.Publisher that persists order and trade events in
// the background, batching writes. It is used when Kafka is not configured;
// otherwise the Kafka persister consumes the event stream instead.
//
// A failed write is retried until it succeeds, while new events wait in the
// buffer. Events are dropped (and counted) only if the buffer fills up, or if
// the database is still down closeTimeout after Close is called.
type AsyncWriter struct {
	store   events.BatchWriter
	ch      chan events.Event
	done    chan struct{}
	closing context.Context
	close   context.CancelFunc
}

const closeTimeout = 10 * time.Second

func NewAsyncWriter(store events.BatchWriter, buffer int) *AsyncWriter {
	w := &AsyncWriter{store: store, ch: make(chan events.Event, buffer), done: make(chan struct{})}
	w.closing, w.close = context.WithCancel(context.Background())
	go w.run()
	return w
}

func (w *AsyncWriter) Publish(e events.Event) {
	if e.Type == events.BookUpdate {
		return
	}
	select {
	case w.ch <- e:
	default:
		metrics.SinkErrors.WithLabelValues("postgres_dropped").Inc()
		slog.Error("postgres writer buffer full; dropping event", "type", e.Type)
	}
}

func (w *AsyncWriter) run() {
	defer close(w.done)
	batch := make([]events.Event, 0, 4096)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		w.write(batch)
		batch = batch[:0]
	}
	for e := range w.ch {
		batch = append(batch, e)
	drain:
		for len(batch) < cap(batch) {
			select {
			case e, ok := <-w.ch:
				if !ok {
					break drain
				}
				batch = append(batch, e)
			default:
				break drain
			}
		}
		flush()
	}
	flush()
}

// write persists a batch, retrying with backoff until it succeeds or the
// writer has been shut down.
func (w *AsyncWriter) write(batch []events.Event) {
	for wait := 100 * time.Millisecond; ; wait = min(2*wait, 5*time.Second) {
		ctx, cancel := context.WithTimeout(w.closing, 10*time.Second)
		err := w.store.WriteBatch(ctx, batch)
		cancel()
		if err == nil {
			metrics.SinkWrites.WithLabelValues("postgres").Add(float64(len(batch)))
			return
		}
		metrics.SinkErrors.WithLabelValues("postgres").Inc()
		slog.Error("postgres write failed; retrying", "events", len(batch), "err", err)
		select {
		case <-w.closing.Done():
			metrics.SinkErrors.WithLabelValues("postgres_dropped").Add(float64(len(batch)))
			slog.Error("shutting down with unsaved events", "events", len(batch))
			return
		case <-time.After(wait):
		}
	}
}

// Close flushes pending events and stops the writer, giving up on the database
// after closeTimeout.
func (w *AsyncWriter) Close() {
	close(w.ch)
	t := time.AfterFunc(closeTimeout, w.close)
	<-w.done
	t.Stop()
	w.close()
}
