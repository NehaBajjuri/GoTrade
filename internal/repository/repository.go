package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/NehaBajjuri/gotrade/internal/models"
)

type Store struct {
	db *sql.DB
}

// NewStore creates a new PostgreSQL store.
func NewStore(connStr string) (*Store, error) {
	db, err := sql.Connect("pgx", connStr)
	if err != nil {
		return nil, fmt.Errorf("connecting to database: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("pinging database: %w", err)
	}

	// Initialize schema
	if err := initSchema(db); err != nil {
		return nil, fmt.Errorf("initializing schema: %w", err)
	}

	return &Store{db: db}, nil
}

func initSchema(db *sql.DB) error {
	ctx := context.Background()
	queries := []string{
		`
		CREATE TABLE IF NOT EXISTS orders (
			id VARCHAR(50) PRIMARY KEY,
			symbol VARCHAR(20) NOT NULL,
			side VARCHAR(4) NOT NULL,
			type VARCHAR(10) NOT NULL,
			price NUMERIC(10, 2) NOT NULL,
			quantity NUMERIC(10, 2) NOT NULL,
			filled_quantity NUMERIC(10, 2) DEFAULT 0,
			status VARCHAR(20) DEFAULT 'NEW',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
		`,
		`
		CREATE TABLE IF NOT EXISTS trades (
			id VARCHAR(50) PRIMARY KEY,
			symbol VARCHAR(20) NOT NULL,
			price NUMERIC(10, 2) NOT NULL,
			quantity NUMERIC(10, 2) NOT NULL,
			buy_order_id VARCHAR(50) NOT NULL,
			sell_order_id VARCHAR(50) NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
		`,
		`
		CREATE TABLE IF NOT EXISTS market_data (
			symbol VARCHAR(20) PRIMARY KEY,
			best_bid NUMERIC(10, 2),
			best_ask NUMERIC(10, 2),
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
		`,
	}

	for _, q := range queries {
		if _, err := db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("running schema: %w", err)
		}
	}

	return nil
}

// CreateOrder persists an order.
func (s *Store) CreateOrder(order *models.Order) error {
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err := s.db.ExecContext(ctx,
		`INSERT INTO orders (id, symbol, side, type, price, quantity, filled_quantity, status, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		order.ID, order.Symbol, order.Side, order.Type, order.Price, order.Quantity,
		order.FilledQty, order.Status, order.CreatedAt, order.UpdatedAt,
	)
	return err
}

// UpdateOrder updates an order's filled quantity and status.
func (s *Store) UpdateOrder(orderID string, filledQty int64, status models.OrderStatus) error {
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err := s.db.ExecContext(ctx,
		`UPDATE orders SET filled_quantity = $1, status = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $3`,
		filledQty, status, orderID,
	)
	return err
}

// GetOrder retrieves an order by ID.
func (s *Store) GetOrder(id string) (*models.Order, error) {
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var order models.Order
	err := s.db.QueryRowContext(ctx,
		`SELECT id, symbol, side, type, price, quantity, filled_quantity, status, created_at, updated_at
		 FROM orders WHERE id = $1`,
		id,
	).Scan(
		&order.ID, &order.Symbol, &order.Side, &order.Type,
		&order.Price, &order.Quantity, &order.FilledQty, &order.Status,
		&order.CreatedAt, &order.UpdatedAt,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &order, nil
}

// InsertTrade persists a trade.
func (s *Store) InsertTrade(trade *models.Trade) error {
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err := s.db.ExecContext(ctx,
		`INSERT INTO trades (id, symbol, price, quantity, buy_order_id, sell_order_id, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		trade.ID, trade.Symbol, trade.Price, trade.Quantity,
		trade.BuyOrderID, trade.SellOrderID, trade.Timestamp,
	)
	return err
}

// Health checks database connectivity.
func (s *Store) Health() error {
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()
	return s.db.PingContext(ctx)
}

// Close closes the database connection.
func (s *Store) Close() error {
	return s.db.Close()
}