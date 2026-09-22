package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/NehaBajjuri/gotrade/internal/metrics"
)

// Topics names the Kafka topic for each event type.
type Topics struct {
	Orders     string
	Trades     string
	MarketData string
}

func DefaultTopics(prefix string) Topics {
	return Topics{Orders: prefix + ".orders", Trades: prefix + ".trades", MarketData: prefix + ".marketdata"}
}

func (t Topics) For(typ Type) string {
	switch typ {
	case OrderUpdate:
		return t.Orders
	case TradeUpdate:
		return t.Trades
	default:
		return t.MarketData
	}
}

// KafkaPublisher streams events to Kafka asynchronously. Messages are keyed by
// symbol so every event for a symbol lands in one partition, in order.
type KafkaPublisher struct {
	w      *kafka.Writer
	topics Topics
}

// EnsureTopics creates the topics if they do not exist.
func EnsureTopics(ctx context.Context, brokers []string, topics Topics, partitions int) error {
	var conn *kafka.Conn
	var err error
	for attempt := 1; attempt <= 20; attempt++ {
		if conn, err = kafka.DialContext(ctx, "tcp", brokers[0]); err == nil {
			break
		}
		slog.Warn("waiting for kafka", "attempt", attempt, "err", err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return err
	}
	defer conn.Close()
	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	cc, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer cc.Close()
	cfgs := []kafka.TopicConfig{}
	for _, t := range []string{topics.Orders, topics.Trades, topics.MarketData} {
		cfgs = append(cfgs, kafka.TopicConfig{Topic: t, NumPartitions: partitions, ReplicationFactor: 1})
	}
	return cc.CreateTopics(cfgs...)
}

func NewKafkaPublisher(brokers []string, topics Topics) *KafkaPublisher {
	return &KafkaPublisher{
		topics: topics,
		w: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Balancer:     &kafka.Hash{},
			BatchTimeout: 5 * time.Millisecond,
			BatchSize:    500,
			RequiredAcks: kafka.RequireOne,
			Async:        true,
			Completion: func(msgs []kafka.Message, err error) {
				if err != nil {
					metrics.SinkErrors.WithLabelValues("kafka").Add(float64(len(msgs)))
					slog.Error("kafka write failed", "messages", len(msgs), "err", err)
					return
				}
				metrics.SinkWrites.WithLabelValues("kafka").Add(float64(len(msgs)))
			},
		},
	}
}

func (k *KafkaPublisher) Publish(e Event) {
	b, err := json.Marshal(e)
	if err != nil {
		return
	}
	// Async writer: returns immediately, batches in the background.
	_ = k.w.WriteMessages(context.Background(), kafka.Message{
		Topic: k.topics.For(e.Type),
		Key:   []byte(e.Symbol),
		Value: b,
	})
}

func (k *KafkaPublisher) Close() error { return k.w.Close() }

// BatchWriter persists a batch of events (implemented by postgres.Store).
type BatchWriter interface {
	WriteBatch(ctx context.Context, evs []Event) error
}

// Persister consumes order and trade events from Kafka and writes them to
// the database. Offsets are committed only after a successful write, so
// events are delivered at least once; writes are idempotent.
type Persister struct {
	r      *kafka.Reader
	store  BatchWriter
	client *kafka.Client
	group  string
	topics []string
}

func NewPersister(brokers []string, group string, topics Topics, store BatchWriter) *Persister {
	return &Persister{
		store:  store,
		client: &kafka.Client{Addr: kafka.TCP(brokers...), Timeout: 10 * time.Second},
		group:  group,
		topics: []string{topics.Orders, topics.Trades},
		r: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     brokers,
			GroupID:     group,
			GroupTopics: []string{topics.Orders, topics.Trades},
			MinBytes:    1,
			MaxBytes:    10 << 20,
			MaxWait:     100 * time.Millisecond,
			StartOffset: kafka.FirstOffset,
		}),
	}
}

// Run consumes until ctx is cancelled.
func (p *Persister) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if _, err := p.batch(ctx, ctx); err != nil && ctx.Err() == nil {
			slog.Error("kafka fetch failed", "err", err)
			time.Sleep(time.Second)
		}
	}
}

// CatchUp persists every order and trade event already in Kafka, returning
// once the consumer group has no lag. The server calls it before rebuilding
// its books from PostgreSQL, so events produced just before a restart (still
// in Kafka, not yet in the database) are not lost from the recovered state.
func (p *Persister) CatchUp(ctx context.Context) (int, error) {
	total := 0
	for {
		lag, err := p.lag(ctx)
		if err != nil {
			return total, fmt.Errorf("measure consumer lag: %w", err)
		}
		if lag == 0 {
			return total, nil
		}
		// The first fetch joins the consumer group, which can take a while.
		fetchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		n, err := p.batch(ctx, fetchCtx)
		cancel()
		total += n
		if err != nil {
			return total, fmt.Errorf("catch up (%d events behind): %w", lag, err)
		}
	}
}

// lag is the number of order and trade events not yet committed by the group.
func (p *Persister) lag(ctx context.Context) (int64, error) {
	meta, err := p.client.Metadata(ctx, &kafka.MetadataRequest{Topics: p.topics})
	if err != nil {
		return 0, err
	}
	parts := map[string][]int{}
	reqs := map[string][]kafka.OffsetRequest{}
	for _, t := range meta.Topics {
		if t.Error != nil {
			continue // topic not created yet: nothing to catch up on
		}
		for _, pt := range t.Partitions {
			parts[t.Name] = append(parts[t.Name], pt.ID)
			reqs[t.Name] = append(reqs[t.Name], kafka.FirstOffsetOf(pt.ID), kafka.LastOffsetOf(pt.ID))
		}
	}
	if len(parts) == 0 {
		return 0, nil
	}
	ends, err := p.client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: reqs})
	if err != nil {
		return 0, err
	}
	committed, err := p.client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: p.group, Topics: parts})
	if err != nil {
		return 0, err
	}
	done := map[string]map[int]int64{}
	for topic, ps := range committed.Topics {
		done[topic] = map[int]int64{}
		for _, pt := range ps {
			done[topic][pt.Partition] = pt.CommittedOffset
		}
	}
	var lag int64
	for topic, ps := range ends.Topics {
		for _, pt := range ps {
			at, ok := done[topic][pt.Partition]
			if !ok || at < 0 {
				at = pt.FirstOffset // never committed: starts at the beginning
			}
			if pt.LastOffset > at {
				lag += pt.LastOffset - at
			}
		}
	}
	return lag, nil
}

// batch fetches up to 500 events (waiting on fetchCtx for the first one),
// persists them, and commits their offsets. It returns how many it handled.
func (p *Persister) batch(ctx, fetchCtx context.Context) (int, error) {
	const maxBatch = 500
	msgs := make([]kafka.Message, 0, maxBatch)
	m, err := p.r.FetchMessage(fetchCtx)
	if err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return 0, nil
		}
		return 0, err
	}
	msgs = append(msgs, m)

	// Gather whatever else arrives within a short window into one batch.
	gather, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	for len(msgs) < maxBatch {
		m, err := p.r.FetchMessage(gather)
		if err != nil {
			break
		}
		msgs = append(msgs, m)
	}
	cancel()

	evs := make([]Event, 0, len(msgs))
	for _, m := range msgs {
		if e, err := Decode(m.Value); err == nil {
			evs = append(evs, e)
		} else {
			slog.Error("bad event on kafka", "topic", m.Topic, "offset", m.Offset, "err", err)
		}
	}
	for {
		wctx, wcancel := context.WithTimeout(ctx, 10*time.Second)
		err := p.store.WriteBatch(wctx, evs)
		wcancel()
		if err == nil {
			metrics.SinkWrites.WithLabelValues("persister").Add(float64(len(evs)))
			break
		}
		metrics.SinkErrors.WithLabelValues("persister").Inc()
		slog.Error("persist failed; retrying", "err", err)
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	if err := p.r.CommitMessages(ctx, msgs...); err != nil && ctx.Err() == nil {
		return len(msgs), fmt.Errorf("kafka commit: %w", err)
	}
	return len(msgs), nil
}

func (p *Persister) Close() error { return p.r.Close() }
