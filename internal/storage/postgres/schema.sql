CREATE TABLE IF NOT EXISTS orders (
    id               TEXT PRIMARY KEY,
    client_order_id  TEXT,
    account_id       TEXT NOT NULL,
    symbol           TEXT NOT NULL,
    side             TEXT NOT NULL,
    type             TEXT NOT NULL,
    price            NUMERIC(18, 4) NOT NULL,
    quantity         BIGINT NOT NULL,
    filled_quantity  BIGINT NOT NULL DEFAULT 0,
    avg_fill_price   NUMERIC(18, 4) NOT NULL DEFAULT 0,
    status           TEXT NOT NULL,
    reject_reason    TEXT,
    seq              BIGINT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS orders_open_idx ON orders (seq) WHERE status IN ('NEW', 'PARTIALLY_FILLED');
CREATE INDEX IF NOT EXISTS orders_account_idx ON orders (account_id, created_at DESC);

CREATE TABLE IF NOT EXISTS trades (
    id               TEXT PRIMARY KEY,
    symbol           TEXT NOT NULL,
    price            NUMERIC(18, 4) NOT NULL,
    quantity         BIGINT NOT NULL,
    buy_order_id     TEXT NOT NULL,
    sell_order_id    TEXT NOT NULL,
    buy_account_id   TEXT NOT NULL,
    sell_account_id  TEXT NOT NULL,
    taker_side       TEXT NOT NULL,
    executed_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS trades_symbol_time_idx ON trades (symbol, executed_at DESC);

CREATE TABLE IF NOT EXISTS account_limits (
    account_id          TEXT PRIMARY KEY,
    max_order_qty       BIGINT NOT NULL,
    max_order_notional  NUMERIC(18, 2) NOT NULL,
    max_position        BIGINT NOT NULL,
    max_open_orders     INT NOT NULL,
    max_daily_notional  NUMERIC(18, 2) NOT NULL,
    price_band_pct      NUMERIC(8, 4) NOT NULL,
    trading_enabled     BOOLEAN NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
