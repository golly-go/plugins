package kafka

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golly-go/golly"
	"github.com/segmentio/encoding/json"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Producer handles Kafka message publishing with reliability guarantees
type Producer struct {
	// client is the franz-go client used for publishing
	client *kgo.Client

	// config contains the producer configuration
	config Config

	// topics caches logical -> broker topic names so Publish doesn't
	// allocate a new prefixed string on every call.
	topics sync.Map // map[string]string

	running atomic.Bool
	cancel  context.CancelFunc
	ctx     context.Context
}

// NewProducer creates a new Kafka producer with the given franz-go client and configuration
func NewProducer(client *kgo.Client, config Config) *Producer {
	ctx, cancel := context.WithCancel(context.Background())

	return &Producer{
		client: client,
		config: config,
		cancel: cancel,
		ctx:    ctx,
	}
}

// PublishRaw queues record on topic and returns; delivery failures are logged.
// Cancelling ctx (or record.Context) does not stop delivery, so a publish waits
// for space in a full buffer regardless of the caller's context.
func (p *Producer) PublishRaw(ctx context.Context, topic string, record *kgo.Record) {
	tp := p.topicName(topic)

	if traceEnabled() {
		golly.DefaultLogger().Tracef("[KAFKA] publishing message to topic %s", tp)
	}

	record.Topic = tp

	// Use async Produce to allow franz-go to batch messages efficiently.
	// The client handles internal synchronization and buffering.
	record.Context = detach(record.Context) // franz-go checks this one too
	p.client.Produce(detach(ctx), record, logDelivery)

}

// detach keeps ctx's values but drops its cancellation: franz-go fails buffered
// records whose context is done, losing a message published as a request ends.
// context.WithoutCancel rather than golly's Detach: only franz-go reads this
// context afterwards, and it allocates less.
func detach(ctx context.Context) context.Context {
	if ctx == nil || ctx.Done() == nil {
		return ctx
	}
	return context.WithoutCancel(ctx)
}

// topicName returns the broker topic for topic, applying TopicPrefix once per
// distinct topic and serving it from cache afterwards.
func (p *Producer) topicName(topic string) string {
	if p.config.TopicPrefix == "" {
		return topic
	}

	if tp, ok := p.topics.Load(topic); ok {
		return tp.(string)
	}

	tp, _ := p.topics.LoadOrStore(topic, p.config.topicName(topic))
	return tp.(string)
}

// Publish JSON-encodes payload and queues it on topic, keyed by KeyFunc if one
// is configured. It does not wait for the broker: delivery failures are logged,
// and the returned error only reports encoding. See PublishRaw for ctx.
func (p *Producer) Publish(ctx context.Context, topic string, payload any) error {

	// Generate key only if KeyFunc is provided
	var key []byte
	if p.config.KeyFunc != nil {
		key = p.config.KeyFunc(topic, payload)
	}

	// Marshal payload
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("kafka: publish: %w", err)
	}

	// Create record
	record := kgo.Record{Key: key, Value: payloadBytes}
	p.PublishRaw(ctx, topic, &record)

	return nil
}

// logDelivery is the shared promise; r.Topic is the broker topic.
func logDelivery(r *kgo.Record, err error) {
	if err != nil {
		golly.
			DefaultLogger().
			WithError(err).
			Str("topic", r.Topic).
			Errorf("kafka: publish: failed to deliver message")
	}
}

// Flush ensures all pending messages are sent and acknowledged.
// This is important for CLI commands to ensure messages are delivered before exit.
func (p *Producer) Flush(ctx context.Context) error {
	trace("flushing producer - ensuring all messages are sent")

	// Use franz-go's built-in flush method which waits for all
	// buffered records to be acknowledged.
	if err := p.client.Flush(ctx); err != nil {
		trace("flush failed: %v", err)
		return err
	}

	trace("producer flush completed")
	return nil
}

// Stop closes the producer after flushing any pending messages
func (p *Producer) Stop() error {
	if !p.running.Load() {
		return nil
	}
	p.running.Store(false)

	// Create a new context with timeout for the flush operation
	// Don't use p.ctx since we want this to timeout independently
	flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	trace("stopping producer - flushing pending messages")
	if err := p.Flush(flushCtx); err != nil {
		// Buffered records are lost once the client closes.
		golly.DefaultLogger().WithError(err).Errorf("kafka: producer flush failed on stop; undelivered messages are dropped")
		// Don't return error - still want to close the client
	}

	// Cancel the producer's context to stop any lingering operations
	p.cancel()

	// Close the kafka client
	p.client.Close()

	trace("producer stopped")
	return nil
}
