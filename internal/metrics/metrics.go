// Package metrics exposes Prometheus instrumentation for GoTrade.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	OrdersReceived = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gotrade_orders_received_total",
		Help: "Orders received by the order management service.",
	}, []string{"symbol", "side", "type"})

	OrdersRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gotrade_orders_rejected_total",
		Help: "Orders rejected by validation or pre-trade risk, by reason.",
	}, []string{"symbol", "reason"})

	OrdersCancelled = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gotrade_orders_cancelled_total",
		Help: "Orders cancelled (user cancels and unfilled market remainders).",
	}, []string{"symbol"})

	Trades = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gotrade_trades_total",
		Help: "Executed trades.",
	}, []string{"symbol"})

	TradedVolume = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gotrade_traded_volume_total",
		Help: "Executed quantity.",
	}, []string{"symbol"})

	TradedNotional = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gotrade_traded_notional_total",
		Help: "Executed notional value (price x quantity).",
	}, []string{"symbol"})

	OrderLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gotrade_order_processing_seconds",
		Help:    "Time from order receipt to matching complete (risk + match + publish).",
		Buckets: prometheus.ExponentialBuckets(1e-6, 2, 22),
	}, []string{"symbol"})

	BookDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gotrade_book_orders",
		Help: "Resting orders in the book.",
	}, []string{"symbol", "side"})

	LastPrice = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gotrade_last_price",
		Help: "Last traded price.",
	}, []string{"symbol"})

	Spread = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gotrade_spread",
		Help: "Best ask minus best bid.",
	}, []string{"symbol"})

	WSClients = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "gotrade_ws_clients",
		Help: "Connected WebSocket clients.",
	})

	WSDropped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "gotrade_ws_dropped_messages_total",
		Help: "Messages dropped for slow WebSocket clients.",
	})

	SinkErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gotrade_sink_errors_total",
		Help: "Errors or drops writing events to downstream systems.",
	}, []string{"sink"})

	SinkWrites = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gotrade_sink_writes_total",
		Help: "Events written to downstream systems.",
	}, []string{"sink"})

	httpDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gotrade_http_request_duration_seconds",
		Help:    "HTTP request latency.",
		Buckets: prometheus.ExponentialBuckets(1e-5, 2, 20),
	}, []string{"method", "route", "code"})
)

// Handler serves the Prometheus scrape endpoint.
func Handler() http.Handler { return promhttp.Handler() }

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController (and the WebSocket upgrader) reach the
// underlying writer.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Instrument records request latency labelled by the matched route pattern.
func Instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(sw, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		httpDuration.WithLabelValues(r.Method, route, strconv.Itoa(sw.code)).Observe(time.Since(start).Seconds())
	})
}
