// Package config loads server configuration from environment variables.
// Every external dependency is optional: leave its variable empty and the
// server runs that part in memory.
package config

import (
	"os"
	"strconv"
	"strings"

	"github.com/NehaBajjuri/gotrade/internal/risk"
)

type Config struct {
	Addr          string
	Symbols       []string
	DatabaseURL   string
	RedisAddr     string
	RedisPassword string
	KafkaBrokers  []string
	KafkaPrefix   string
	KafkaGroup    string
	KafkaParts    int
	BookDepth     int
	RiskDefaults  risk.Limits
	LotSizes      map[string]float64
}

func Load() Config {
	addr := env("HTTP_ADDR", "")
	if addr == "" {
		addr = ":" + env("PORT", "8080")
	}
	return Config{
		Addr:          addr,
		Symbols:       list(env("SYMBOLS", "AAPL,MSFT,GOOG,AMZN,TSLA,BTCUSDT")),
		DatabaseURL:   env("DATABASE_URL", ""),
		RedisAddr:     env("REDIS_ADDR", ""),
		RedisPassword: env("REDIS_PASSWORD", ""),
		KafkaBrokers:  list(env("KAFKA_BROKERS", "")),
		KafkaPrefix:   env("KAFKA_TOPIC_PREFIX", "gotrade"),
		KafkaGroup:    env("KAFKA_CONSUMER_GROUP", "gotrade-persister"),
		KafkaParts:    envInt("KAFKA_PARTITIONS", 3),
		BookDepth:     envInt("BOOK_DEPTH", 10),
		LotSizes:      lots(env("LOT_SIZES", "BTCUSDT:0.00001")),
		RiskDefaults: risk.Limits{
			MaxOrderQty:      int64(envInt("RISK_MAX_ORDER_QTY", 10_000)),
			MaxOrderNotional: envFloat("RISK_MAX_ORDER_NOTIONAL", 1_000_000),
			MaxPosition:      int64(envInt("RISK_MAX_POSITION", 50_000)),
			MaxOpenOrders:    envInt("RISK_MAX_OPEN_ORDERS", 500),
			MaxDailyNotional: envFloat("RISK_MAX_DAILY_NOTIONAL", 0),
			PriceBandPct:     envFloat("RISK_PRICE_BAND_PCT", 10),
			TradingEnabled:   true,
		},
	}
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return strings.TrimSpace(v)
	}
	return def
}

func envInt(k string, def int) int {
	if n, err := strconv.Atoi(env(k, "")); err == nil {
		return n
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if f, err := strconv.ParseFloat(env(k, ""), 64); err == nil {
		return f
	}
	return def
}

func list(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// lots parses "SYM:size,SYM:size" (symbols not listed trade in whole units).
func lots(s string) map[string]float64 {
	out := map[string]float64{}
	for _, p := range list(s) {
		sym, size, ok := strings.Cut(p, ":")
		if f, err := strconv.ParseFloat(size, 64); ok && err == nil && f > 0 {
			out[strings.ToUpper(strings.TrimSpace(sym))] = f
		}
	}
	return out
}
