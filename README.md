# GoTrade

GoTrade is an electronic trading platform that simulates the core parts of a modern exchange: order management, pre-trade risk, a price-time-priority matching engine, real-time market data, and event streaming to downstream systems.

**Live demo: https://nehabajjuri.github.io/gotrade/**. The demo runs the real Go OMS, risk checks, matching engine and REST handlers compiled to WebAssembly inside your browser tab (`cmd/wasm`), with simulated order flow. PostgreSQL, Redis and Kafka are left out there because static hosting has no servers; run `docker compose up` for the full stack. The [Pages workflow](.github/workflows/pages.yml) rebuilds the demo on every push.

```
            ┌───────────── React UI (web/) ─────────────┐
            │   REST (orders, accounts)   WebSocket (/ws)│
            └──────────────┬────────────────────▲────────┘
                           │                    │ book / trade / order events
┌──────────────────────────▼────────────────────┴──────────────────────────┐
│ Go server (cmd/server)                                                   │
│                                                                          │
│  api ──► oms ──► risk (pre-trade checks, positions, P&L)                 │
│           │                                                              │
│           ├──► matching engine ──► order book      (one per symbol,      │
│           │                                         matched in parallel) │
│           └──► events.Fanout ──┬──► ws hub ──────► browsers               │
│                                ├──► Redis   (positions, book cache, idem)│
│                                └──► Kafka   (orders / trades / mktdata)  │
│                                        │                                 │
│                                        ▼                                 │
│                             Kafka persister ──► PostgreSQL               │
│                                                                          │
│  /metrics ──► Prometheus ──► Grafana                                     │
└──────────────────────────────────────────────────────────────────────────┘
```

## Features

**Matching engine** (`internal/matching`, `internal/orderbook`)
- Price-time priority. Bids are sorted highest first and asks lowest first, and orders at the same price fill in arrival order.
- Limit orders trade at their limit price or better, and any unfilled remainder rests on the book.
- Market orders sweep the book. Any unfilled remainder is cancelled, so they behave as immediate-or-cancel.
- Partial fills, with average fill price tracking. Trades always print at the resting (maker) order's price.
- Each symbol has its own engine and lock, so symbols match concurrently. All book mutations happen under the book's write lock, and readers get copies. The test suite runs under `go test -race`.
- About 240 ns and 2 allocations per order in the matching core (`BenchmarkSubmitOrder`).

**Order lifecycle** (`internal/oms`)
- `NEW → PARTIALLY_FILLED → FILLED`. Open orders can move to `CANCELLED`, and risk failures end in `REJECTED` with a reason.
- Each order gets a server-assigned ID and a global sequence number. An optional `client_order_id` makes submission idempotent (backed by Redis `SET NX`).
- Every state change emits an order event. Every match emits a trade event and a level-2 book snapshot.

**Pre-trade risk** (`internal/risk`). These limits apply per account and can be changed at runtime:

| Check | Rejection code |
|---|---|
| Trading enabled (kill switch) | `TRADING_DISABLED` |
| Max order quantity | `MAX_ORDER_QTY` |
| Max order notional | `MAX_ORDER_NOTIONAL` |
| Max position: worst case of the net position plus all open orders on that side plus the new order | `MAX_POSITION` |
| Max open orders | `MAX_OPEN_ORDERS` |
| Max daily notional (resets at UTC midnight) | `MAX_DAILY_NOTIONAL` |
| Price band against the last trade or contra price (fat-finger check) | `PRICE_BAND` |

Accepted orders reserve exposure, so concurrent orders cannot jointly breach a limit. The reservation is released as the order fills or is cancelled. The risk module also tracks net position, average cost and realized P&L.

**Persistence and streaming**
- **Kafka** (`internal/events/kafka.go`): orders, trades and market data are streamed to `gotrade.orders`, `gotrade.trades` and `gotrade.marketdata`. Messages are keyed by symbol, so each symbol's events stay in order within one partition. The async producer batches writes off the hot path.
- **PostgreSQL** (`internal/storage/postgres`): a Kafka consumer group writes order and trade events to Postgres in batched transactions. It commits offsets only after a successful write, which gives at-least-once delivery, and the writes are idempotent upserts. Without Kafka, a background batch writer persists the events directly.
- **Redis** (`internal/storage/rediscache`): stores net positions per account, the latest book snapshot per symbol, and client-order-ID idempotency keys. Updates are pipelined.
- **Recovery**: on startup the server first persists any order and trade events still waiting in Kafka, and keeps going until the consumer group's lag is zero. Only then does it rebuild the order books from open orders in Postgres, keeping their original time priority. It replays the full trade history to restore positions, average cost and realized P&L, and restores the trade tape, statistics, account limits and today's traded notional. Without Postgres, positions come from Redis.

**Historical replay with real market data** (`cmd/replay`, `internal/replay`)
- The replay tool feeds a real trading day from [Binance's public trade archives](https://github.com/binance/binance-public-data/) (BTCUSDT by default) through the running exchange, trade by trade. It needs no account or API key.
- Each archive is checked against Binance's published SHA-256 checksum and cached in `data/binance/`.
- For each real trade, the resting side places a limit order at the real price and the aggressor sends an order at that same price, so GoTrade's matching engine prints the same trade. Every fill is checked against Binance.
- Verified: in a 20,000-trade run, 100% of trades printed at the exact real price and size. Volume (466.35689 BTC) and VWAP ($47,492.0017) matched to the last digit.
- If the server goes away mid-replay, the tool retries until it's back. Each order carries a `client_order_id`, so a retried order is recognised as a duplicate instead of trading twice. Tested by restarting the server during a replay: 0 trades lost, 0 mismatched.
- You can trade against history: rest a limit order near the price and the replayed market fills it the way the real market would have.
- **Lot sizes**: GoTrade quantities are integers. For BTCUSDT one unit is 0.00001 BTC, Binance's own step size, so real trade sizes are exact. Order value, P&L and metrics all multiply by the lot size, and the UI shows and accepts BTC amounts. Configure lot sizes with `LOT_SIZES`.

**Observability**: Prometheus metrics at `/metrics` cover order and trade rates, order-processing latency histograms (microsecond buckets), rejects by reason, book depth, spread, last price, WebSocket clients, sink writes and errors, and HTTP latency by route. A provisioned Grafana dashboard is included.

## Run it

### Everything in Docker

```powershell
docker compose up --build
docker compose --profile sim up -d simulator   # optional: generate order flow
```

Replay a real day of Bitcoin trades. It defaults to the newest published day at 20x speed:
```powershell
docker compose --profile replay run --rm replay
```
```powershell
docker compose --profile replay run --rm replay -date 2026-12-08 -start 14:00
```

| Service | URL |
|---|---|
| Trading UI | http://localhost:3000 |
| REST / WebSocket API | http://localhost:8080 |
| Grafana (admin / admin) | http://localhost:3001 (dashboard "GoTrade Overview") |
| Prometheus | http://localhost:9090 |

### Locally, without infrastructure

Every dependency is optional. With no `DATABASE_URL`, `REDIS_ADDR` or `KAFKA_BROKERS` set, the server runs fully in memory.

```powershell
go run ./cmd/server
```
```powershell
cd web; npm install; npm run dev        # http://localhost:5173
```
```powershell
go run ./cmd/simulator -rate 200 -workers 8
```
```powershell
go run ./cmd/replay -symbol BTCUSDT -date 2026-12-08 -speed 10
```

Replay flags: `-date` (UTC day; default is the newest published), `-start HH:MM` (UTC time of day), `-speed` (1 = real time, 0 = as fast as possible), `-limit N` (stop after N trades), `-lot` (asset size of one unit). At `-speed 0` it prints a fidelity report comparing every fill with Binance.

### Tests

```powershell
go test -race ./...
```
```powershell
go test -run x -bench . -benchmem ./internal/matching
```

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/v1/orders` | Submit an order: `{account_id, symbol, side, type, price, quantity, client_order_id?}` |
| `GET` | `/api/v1/orders?account_id=&symbol=&status=open` | List orders |
| `GET` | `/api/v1/orders/{id}` | Get an order |
| `DELETE` | `/api/v1/orders/{id}` | Cancel an order |
| `GET` | `/api/v1/marketdata/{symbol}?depth=10` | Level-2 book with last, open, high, low and volume |
| `GET` | `/api/v1/trades/{symbol}?limit=50` | Recent trades |
| `GET` | `/api/v1/symbols` | Tradable symbols |
| `GET` | `/api/v1/instruments` | Symbols with their lot sizes |
| `GET` | `/api/v1/accounts/{id}` | Limits, positions, open orders, P&L |
| `PUT` | `/api/v1/accounts/{id}/limits` | Update risk limits (partial body allowed) |
| `GET` | `/ws?symbols=AAPL,MSFT` | Stream of `book`, `trade` and `order` events |
| `GET` | `/health`, `/metrics` | Health of each dependency, Prometheus metrics |

Status codes: `201` accepted, `400` invalid, `409` duplicate `client_order_id` or order not cancelable, `422` risk rejection (the body includes `code` and the rejected order).

```powershell
curl.exe -X POST localhost:8080/api/v1/orders -H "Content-Type: application/json" -d '{\"account_id\":\"alice\",\"symbol\":\"AAPL\",\"side\":\"BUY\",\"type\":\"LIMIT\",\"price\":190.25,\"quantity\":100}'
```

## Configuration

| Variable | Default | |
|---|---|---|
| `PORT` / `HTTP_ADDR` | `8080` | |
| `SYMBOLS` | `AAPL,MSFT,GOOG,AMZN,TSLA,BTCUSDT` | |
| `LOT_SIZES` | `BTCUSDT:0.00001` | Asset amount per quantity unit, per symbol. Unlisted symbols trade whole units |
| `DATABASE_URL` | none | Enables PostgreSQL |
| `REDIS_ADDR`, `REDIS_PASSWORD` | none | Enables Redis |
| `KAFKA_BROKERS` | none | Comma-separated list. Enables Kafka |
| `KAFKA_TOPIC_PREFIX`, `KAFKA_CONSUMER_GROUP`, `KAFKA_PARTITIONS` | `gotrade`, `gotrade-persister`, `3` | |
| `RISK_MAX_ORDER_QTY` | `10000` | Default limit for new accounts |
| `RISK_MAX_ORDER_NOTIONAL` | `1000000` | |
| `RISK_MAX_POSITION` | `50000` | |
| `RISK_MAX_OPEN_ORDERS` | `500` | |
| `RISK_MAX_DAILY_NOTIONAL` | `0` (off) | |
| `RISK_PRICE_BAND_PCT` | `10` | |

## Layout

```
cmd/server         server entry point and dependency wiring, state recovery
cmd/simulator      market-maker / taker order-flow generator (stock symbols)
cmd/replay         replays a real Binance trading day through GoTrade
internal/replay    Binance archive download, checksum check and parser
internal/api       REST handlers, CORS, middleware
internal/oms       order management: validation, routing, lifecycle, market stats
internal/risk      pre-trade risk, positions, P&L
internal/matching  price-time matching engine
internal/orderbook in-memory limit order book
internal/events    event model, fan-out, Kafka producer and persister
internal/storage   PostgreSQL and Redis
internal/ws        WebSocket hub
internal/metrics   Prometheus instrumentation
web/               React + TypeScript trading UI
deploy/            Prometheus and Grafana provisioning
```
