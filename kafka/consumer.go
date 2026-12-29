package kafka

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golly-go/golly"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	pollTimeout      = 10 * time.Second
	maxRetryBackoff  = 30 * time.Second
	baseRetryBackoff = 1 * time.Second
)

// SubscribeOptions configures how a consumer subscribes to topics.
type SubscribeOptions struct {
	GroupID       string        // Consumer group ID for load balancing and offset tracking
	StartPosition StartPosition // Where to start consuming from (only for new groups)

	// AbsoluteTopics subscribes to topics by their exact broker names, skipping
	// TopicPrefix, for consuming another service's topics (e.g.
	// "arbr-control-events.instance"). Message.Topic is then the broker name.
	// GroupPrefix still applies.
	AbsoluteTopics bool
}

// Header represents a Kafka message header. Alias of kgo.RecordHeader so
// Message.Headers shares the record's slice instead of copying it.
type Header = kgo.RecordHeader

// Message represents a Kafka message consumed from a topic.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time
}

// GetHeader returns the value of the first header with the given key.
func (m Message) GetHeader(key string) []byte {
	for _, h := range m.Headers {
		if h.Key == key {
			return h.Value
		}
	}
	return nil
}

// Consumer defines the interface for consuming Kafka messages.
// Implementations must be safe for concurrent use.
type Consumer interface {
	// Handler is called for each message. Return an error to prevent offset commit
	// and trigger redelivery after restart (at-least-once semantics). A panic
	// or runtime.Goexit is treated the same way.
	Handler(ctx context.Context, msg Message) error

	// SubscribeOptions returns the subscription configuration.
	SubscribeOptions() SubscribeOptions
}

// consumerClient is the slice of *kgo.Client a consumerHandle uses, so the
// poll/commit/restart loop can be exercised without a broker.
type consumerClient interface {
	PollFetches(ctx context.Context) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	Close()
}

// consumerHandle wraps a Consumer with its Kafka client and configuration.
// A single handle can span multiple topics — one kgo.Client subscribed to
// several topics at once is far cheaper (one set of broker connections, one
// group-coordination session) than one client per topic, and franz-go
// supports it natively. Records still carry their own Message.Topic, so a
// Handler that cares which topic a message came from can still branch on it.
type consumerHandle struct {
	client   consumerClient   // Kafka client (created lazily, re-created on restart)
	consumer Consumer         // User's consumer implementation
	opts     SubscribeOptions // Subscription options
	topics   []string         // Topic names as named on the broker (TopicPrefix applied)
	topicStr string           // topics joined, for logging
	groupID  string           // Consumer group ID as named on the broker (GroupPrefix applied)
	tracker  any              // Optional caller-supplied label, used only for logging
	config   Config           // Plugin config (used to strip TopicPrefix from received topics)

	// newClient builds this handle's client; run calls it again to restart
	// the subscription after a handler error.
	newClient func() (consumerClient, error)
	// restarts counts restarts since a record was last handled; it sets the
	// backoff. Only run and the goroutine it is waiting on touch it.
	restarts int
	// backoff overrides calculateBackoff (tests only).
	backoff func(retries int) time.Duration

	// ctx/cancel are derived from the manager's context when this handle is
	// started. Cancelling them stops only this subscription - unlike the
	// manager's own context, which stops every subscription at once.
	// Cancelling ctx stops polling; the record being handled still finishes.
	ctx    context.Context
	cancel context.CancelFunc
	// workCtx is passed to Handler and used for commits. It is the manager's
	// and is cancelled only when a drain deadline passes.
	workCtx context.Context
	done    chan struct{} // closed when run() returns, so unsubscribe can wait for cleanup
}

// run consumes until ctx is done. A panic or runtime.Goexit anywhere in the
// consume loop restarts the subscription, so it never ends unannounced.
func (h *consumerHandle) run(ctx context.Context) error {
	defer h.isolate(h.closeClient)

	log := h.logger()
	log.Tracef("consumer starting (topics=%s group=%s)", h.topicList(), h.groupID)

	for {
		var err error
		if h.isolate(func() { err = h.consume(ctx) }) {
			return err
		}

		h.isolate(h.closeClient)
		h.restarts++
		backoff := h.retryBackoff(h.restarts - 1)
		log.Errorf("consumer crashed, restarting subscription in %v (topics=%s group=%s attempt=%d)",
			backoff, h.topicList(), h.groupID, h.restarts)

		if err := sleepCtx(ctx, backoff); err != nil {
			return err
		}
	}
}

// isolate runs fn on its own goroutine, the only way to outlive a
// runtime.Goexit, and waits for it. It logs a panic or Goexit and reports
// whether fn returned normally.
func (h *consumerHandle) isolate(fn func()) (returned bool) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if returned {
				return
			}
			cause := "runtime.Goexit"
			if v := recover(); v != nil {
				cause = "panic: " + panicText(v)
			}
			h.logger().Errorf("consumer %s (topics=%s group=%s)\n%s", cause, h.topicList(), h.groupID, debug.Stack())
		}()
		fn()
		returned = true
	}()
	<-done
	return returned
}

// panicText describes a recovered value. Anything but an error or a string may
// be the message itself, so only its type is named.
func panicText(v any) string {
	switch v.(type) {
	case error, string:
		return fmt.Sprint(v)
	}
	return fmt.Sprintf("%T", v)
}

// consume is the main polling loop for a consumer. It continuously polls Kafka for messages,
// processes them using the consumer's Handler, and commits offsets after successful processing.
//
// A Handler error restarts the subscription: the client is closed without
// committing the failed record and re-created after a backoff, so the group
// resumes from its last committed offset and the record is redelivered.
// Groupless subscriptions have no committed offset and resume from
// StartPosition instead.
//
// A poll that returns only partition errors backs off; one that also returns
// records is processed straight away.
func (h *consumerHandle) consume(ctx context.Context) error {
	log := h.logger()

	retries := 0
	for {
		// Check if we should exit
		if err := ctx.Err(); err != nil {
			return err
		}

		// Re-create the client after a restart
		if h.client == nil {
			client, err := h.newClient()
			if err != nil {
				h.restarts++
				backoff := h.retryBackoff(h.restarts - 1)
				log.Warnf("restart failed, retrying in %v (attempt=%d): %v", backoff, h.restarts, err)
				if err := sleepCtx(ctx, backoff); err != nil {
					return err
				}
				continue
			}
			h.client = client
		}

		// Poll for messages with timeout
		fetches, err := h.poll(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return err
			}

			// Handle transient errors with exponential backoff
			retries++
			backoff := h.retryBackoff(retries)
			log.Warnf("poll error, retrying in %v: %v", backoff, err)

			if err := sleepCtx(ctx, backoff); err != nil {
				return err
			}
			continue
		}

		// Reset retry counter on successful poll
		retries = 0

		// Process fetched records
		failed, _, err := h.processFetches(ctx, fetches, log)
		if err == nil {
			continue
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		// At-least-once: the failed record was not committed. Drop the
		// client (its fetch position is past the record) and rejoin from
		// the last committed offset after a backoff.
		h.restarts++
		backoff := h.retryBackoff(h.restarts - 1)
		log.Warnf("handler error, restarting subscription in %v (topic=%s partition=%d offset=%d attempt=%d): %v",
			backoff, failed.Topic, failed.Partition, failed.Offset, h.restarts, err)

		h.closeClient()

		if err := sleepCtx(ctx, backoff); err != nil {
			return err
		}
	}
}

// sleepCtx waits for d or until ctx is done, returning ctx's error if so.
func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// poll fetches messages from Kafka with a timeout. It returns an error only
// when the fetch holds no records: the client is already positioned past any
// it returned, so dropping them because another partition failed would let the
// next commit skip them.
func (h *consumerHandle) poll(ctx context.Context) (kgo.Fetches, error) {
	pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()

	fetches := h.client.PollFetches(pollCtx)

	// Check for fetch-level errors. Partition errors that come with records are
	// left in fetches for processFetches to log.
	if err := fetches.Err(); err != nil && fetches.NumRecords() == 0 {
		// Ignore our internal poll timeout - it just means no data
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return kgo.Fetches{}, nil
		}
		return kgo.Fetches{}, err
	}

	return fetches, nil
}

// processFetches handles all records in a fetch result. On a Handler error
// it stops, commits the records handled before the failure, and returns the
// failed record. handled counts records whose Handler succeeded.
//
// Once ctx (the stop signal) is done it handles no further records, commits
// those already handled, and returns ctx's error; the rest are redelivered to
// the group's next owner.
func (h *consumerHandle) processFetches(ctx context.Context, fetches kgo.Fetches, log *golly.Entry) (failed *kgo.Record, handled int, err error) {
	if fetches.NumRecords() == 0 {
		return nil, 0, nil
	}

	// Log partition-level errors
	fetches.EachError(func(topic string, partition int32, err error) {
		log.Errorf("partition error (topic=%s partition=%d): %v", topic, partition, err)
	})

	// However processing ends - error, stop, panic or Goexit - what was
	// handled is committed.
	committed := false
	defer func() {
		if handled > 0 {
			h.restarts = 0 // progress was made
		}
		if !committed {
			h.commitHandled(fetches, handled, log)
		}
	}()

	// Process all records in the fetch
	for _, fetch := range fetches {
		for _, record := range fetch.Topics {
			for _, partition := range record.Partitions {
				for _, r := range partition.Records {
					if err := ctx.Err(); err != nil {
						return nil, handled, err
					}
					if err := h.processRecord(h.workCtx, r); err != nil {
						// On error, we stop processing this batch to preserve offset order
						return r, handled, err
					}
					handled++
				}
			}
		}
	}

	// Commit all records in this fetch at once for efficiency
	if h.groupID != "" {
		if err := h.client.CommitRecords(h.workCtx, fetches.Records()...); err != nil {
			log.Warnf("failed to commit offsets for batch: %v", err)
			// We don't return error here because the messages were processed successfully.
			// The next commit will include these offsets anyway.
		}
	}

	committed = true
	return nil, handled, nil
}

// commitHandled commits the first n records of fetches (those handled before
// a failure, crash or stop) so only the unhandled records are redelivered.
//
// With StartFromLatest it also commits the position of each partition none of
// whose records were handled: a partition the group has never committed would
// otherwise restart at the end of the log, past them.
//
// Error and stop paths only, so the allocations are fine.
func (h *consumerHandle) commitHandled(fetches kgo.Fetches, n int, log *golly.Entry) {
	if h.groupID == "" {
		return
	}
	latest := h.opts.StartPosition == StartFromLatest
	done := make([]*kgo.Record, 0, n)
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		take := min(n, len(p.Records))
		done = append(done, p.Records[:take]...)
		n -= take
		if latest && take == 0 && len(p.Records) > 0 {
			// CommitRecords commits Offset+1: the first unhandled record.
			first := p.Records[0]
			done = append(done, &kgo.Record{Topic: first.Topic, Partition: first.Partition, Offset: first.Offset - 1, LeaderEpoch: first.LeaderEpoch})
		}
	})
	if len(done) == 0 {
		return
	}
	if err := h.client.CommitRecords(h.workCtx, done...); err != nil {
		log.Warnf("failed to commit handled offsets: %v", err)
	}
}

// processRecord handles a single Kafka record: converts it to a Message,
// calls the user's Handler. Offsets are committed in batch by processFetches;
// on error the record is not committed and consume restarts the subscription.
// A panic is returned as an error; a Goexit can only be logged here, and run
// restarts the subscription.
func (h *consumerHandle) processRecord(ctx context.Context, record *kgo.Record) (err error) {
	returned := false
	defer func() {
		if !returned {
			err = h.handlerCrashed(record, recover())
		}
	}()

	msg := h.convertRecord(record)

	// At-least-once: do not commit on error; record will be redelivered
	err = h.consumer.Handler(ctx, msg)
	returned = true
	return err
}

// handlerCrashed logs a Handler that panicked (v is the recovered value) or
// called runtime.Goexit (v is nil), and returns it as an error.
func (h *consumerHandle) handlerCrashed(record *kgo.Record, v any) error {
	cause := "runtime.Goexit"
	if v != nil {
		cause = "panic: " + panicText(v)
	}
	h.logger().Errorf("handler %s (topic=%s partition=%d offset=%d group=%s)\n%s",
		cause, record.Topic, record.Partition, record.Offset, h.groupID, debug.Stack())
	return fmt.Errorf("handler %s", cause)
}

// convertRecord transforms a kgo.Record into our Message type.
func (h *consumerHandle) convertRecord(record *kgo.Record) Message {
	msg := Message{
		Topic:     h.config.messageTopic(record.Topic, h.opts.AbsoluteTopics),
		Partition: record.Partition,
		Offset:    record.Offset,
		Key:       record.Key,
		Value:     record.Value,
		Headers:   record.Headers,
		Timestamp: record.Timestamp,
	}

	return msg
}

// calculateBackoff computes exponential backoff (baseRetryBackoff << retries)
// with a maximum cap. Doubling stops at the cap so large retry counts can't
// overflow into a zero or negative wait.
func (h *consumerHandle) calculateBackoff(retries int) time.Duration {
	backoff := baseRetryBackoff
	for i := 0; i < retries && backoff < maxRetryBackoff; i++ {
		backoff *= 2
	}
	return min(backoff, maxRetryBackoff)
}

// retryBackoff returns the wait before retry number retries (0-based).
func (h *consumerHandle) retryBackoff(retries int) time.Duration {
	if h.backoff != nil {
		return h.backoff(retries)
	}
	return h.calculateBackoff(retries)
}

// closeClient closes and drops the client, if any. It is dropped first so a
// panic in Close can't leave it to be reused.
func (h *consumerHandle) closeClient() {
	if client := h.client; client != nil {
		h.client = nil
		client.Close()
	}
}

// topicList returns this handle's topics (as named on the broker) for logging.
func (h *consumerHandle) topicList() string {
	return h.topicStr
}

// trackerLabel formats a caller-supplied tracker for logging. tracker is
// documented as a small label (string, ID, etc.), but nothing enforces that -
// if a caller passes a large struct instead, a raw %v would dump every field
// (including unexported pointers) into every consumer log line. Only values
// that print compactly are shown as-is; anything else falls back to its type
// name.
func trackerLabel(tracker any) any {
	if tracker == nil {
		return nil
	}
	if s, ok := tracker.(fmt.Stringer); ok {
		return s.String()
	}
	switch tracker.(type) {
	case string, error,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64, bool:
		return tracker
	default:
		return fmt.Sprintf("%T", tracker)
	}
}

// logger creates a structured logger for this consumer.
func (h *consumerHandle) logger() *golly.Entry {
	return golly.DefaultLogger().WithFields(golly.Fields{
		"topics":  h.topicList(),
		"group":   h.groupID,
		"tracker": trackerLabel(h.tracker),
	})
}

// ConsumerManager manages the lifecycle of all Kafka consumers.
type ConsumerManager struct {
	config    Config
	consumers map[string]*consumerHandle
	// ctx is cancelled by Stop so consumers stop polling. workCtx is the
	// handler and commit context, cancelled only when a drain deadline passes.
	ctx      context.Context
	cancel   context.CancelFunc
	workCtx  context.Context
	cancelWk context.CancelFunc
	wg       sync.WaitGroup
	mu       sync.RWMutex
	running  atomic.Bool
	nextID   atomic.Uint64
}

// Subscription represents a single call to Subscribe. Use Stop to tear down
// just that subscription - its Kafka client, its goroutine, and its
// bookkeeping in the manager - without touching any other subscription,
// even one registered for the same topic and group.
//
// Callers that Subscribe on behalf of something with its own lifecycle
// (a websocket/SSE connection, a job, a request) must Stop the returned
// Subscription when that thing goes away. Nothing does this automatically:
// each Subscribe call gets its own independent Kafka client, so failing to
// Stop it leaks that client and its goroutines for the remaining lifetime
// of the process.
type Subscription struct {
	id string
	cm *ConsumerManager
}

// Stop cancels this subscription and blocks until its goroutine has exited
// and its Kafka client has closed. Safe to call more than once, and safe to
// call on a nil *Subscription.
func (s *Subscription) Stop() error {
	if s == nil || s.cm == nil {
		return nil
	}
	return s.cm.unsubscribe(s.id)
}

// NewConsumerManager creates a new consumer manager.
func NewConsumerManager(config Config) *ConsumerManager {
	return &ConsumerManager{
		config:    config,
		consumers: make(map[string]*consumerHandle),
	}
}

// IsRunning returns true if the manager is currently running.
func (cm *ConsumerManager) IsRunning() bool {
	return cm.running.Load()
}

// Start begins consuming messages from all registered consumers.
// Returns an error if any consumer fails to start.
func (cm *ConsumerManager) Start() error {
	if !cm.running.CompareAndSwap(false, true) {
		return nil // Already running
	}

	cm.begin()

	cm.mu.RLock()
	defer cm.mu.RUnlock()

	golly.DefaultLogger().Infof("[kafka] starting %d consumers", len(cm.consumers))

	// Start all consumers, collecting any errors
	var errs []error
	for id, handle := range cm.consumers {
		if err := cm.startConsumer(id, handle); err != nil {
			golly.DefaultLogger().Errorf("[kafka] failed to start consumer %s", err)
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// begin creates the manager's stop and work contexts.
func (cm *ConsumerManager) begin() {
	cm.ctx, cm.cancel = context.WithCancel(context.Background())
	cm.workCtx, cm.cancelWk = context.WithCancel(context.Background())
}

// Stop gracefully stops all consumers and waits for them to finish, however
// long in-flight handlers take.
func (cm *ConsumerManager) Stop() error {
	return cm.StopContext(context.Background())
}

// StopContext stops polling, lets each consumer finish the record it is
// handling, commits what was handled, and waits for the consumers to exit.
// If ctx is done first, handler contexts are cancelled and StopContext
// returns ctx's error without waiting further; uncommitted records are
// redelivered to the group.
func (cm *ConsumerManager) StopContext(ctx context.Context) error {
	if !cm.running.CompareAndSwap(true, false) {
		return nil // Already stopped
	}

	golly.DefaultLogger().Info("[kafka] stopping consumers")

	// Cancel context to signal all consumers to stop polling
	if cm.cancel != nil {
		cm.cancel()
	}
	if cm.cancelWk != nil {
		defer cm.cancelWk()
	}

	// Wait for all consumer goroutines to exit
	exited := make(chan struct{})
	go func() {
		cm.wg.Wait()
		close(exited)
	}()

	select {
	case <-exited:
	case <-ctx.Done():
		golly.DefaultLogger().Warn("[kafka] drain deadline passed, cancelling in-flight handlers")
		return ctx.Err()
	}

	// Close any remaining clients
	cm.mu.RLock()
	for _, consumer := range cm.consumers {
		if consumer.client != nil {
			consumer.client.Close()
		}
	}
	cm.mu.RUnlock()

	golly.DefaultLogger().Info("[kafka] all consumers stopped")
	return nil
}

// Subscribe registers a consumer for one or more topics. All given topics
// are consumed by a single Kafka client under one consumer-group session -
// pass every topic a given consumer cares about in one call rather than
// calling Subscribe once per topic, which would otherwise create a
// separate client (and its own broker connections/goroutines) per topic
// for no reason when it's the same consumer and group. The consumer will
// start immediately if the manager is already running, or when Start() is
// called otherwise.
//
// Each call creates an independent subscription, even if one already exists
// for the same topics and group - e.g. groupless subscriptions (used for
// fan-out consumers like pushing a topic to many websocket/SSE connections)
// always have an empty GroupID and would otherwise be indistinguishable.
// Use the returned Subscription to stop this one later.
func (cm *ConsumerManager) Subscribe(consumer Consumer, topics ...string) (*Subscription, error) {
	return cm.subscribe(nil, consumer, topics...)
}

// Unsubscribe stops sub. Equivalent to sub.Stop(); provided for callers that
// prefer an explicit verb over a method on the returned handle.
func (cm *ConsumerManager) Unsubscribe(sub *Subscription) error {
	if sub == nil {
		return nil
	}
	return cm.unsubscribe(sub.id)
}

func (cm *ConsumerManager) subscribe(tracker any, consumer Consumer, topics ...string) (*Subscription, error) {
	opts := consumer.SubscribeOptions()
	// Suffix with a counter so this is unique per call, not per topic+group -
	// generateSubscriptionID alone is just a human-readable label for logs.
	id := fmt.Sprintf("%s#%d", generateSubscriptionID(topics, opts), cm.nextID.Add(1))

	// Apply TopicPrefix (and GroupPrefix on the handle) once here rather than
	// on every log line.
	brokerTopics := make([]string, len(topics))
	for i, t := range topics {
		brokerTopics[i] = cm.config.subscribeTopic(t, opts.AbsoluteTopics)
	}

	handle := &consumerHandle{
		consumer: consumer,
		opts:     opts,
		topics:   brokerTopics,
		topicStr: strings.Join(brokerTopics, ","),
		groupID:  cm.config.groupName(opts.GroupID),
		tracker:  tracker,
		config:   cm.config,
		client:   nil, // Created lazily when consumer starts
		done:     make(chan struct{}),
	}
	handle.newClient = func() (consumerClient, error) {
		return createConsumerClient(handle, cm.config)
	}

	cm.mu.Lock()
	cm.consumers[id] = handle
	cm.mu.Unlock()

	golly.DefaultLogger().Tracef("[kafka] registered consumer (topics=%s group=%s tracker=%v)", handle.topicList(), handle.groupID, trackerLabel(tracker))

	// If manager is already running, start this consumer immediately
	if cm.ctx != nil && cm.running.Load() {
		if err := cm.startConsumer(id, handle); err != nil {
			cm.mu.Lock()
			delete(cm.consumers, id)
			cm.mu.Unlock()
			return nil, err
		}
	}

	return &Subscription{id: id, cm: cm}, nil
}

// unsubscribe stops one subscription by id: it cancels only that
// subscription's own context (every other subscription is untouched),
// removes it from the manager's bookkeeping, and waits for its goroutine -
// and the Kafka client it owns - to fully shut down.
func (cm *ConsumerManager) unsubscribe(id string) error {
	cm.mu.Lock()
	handle, ok := cm.consumers[id]
	if ok {
		delete(cm.consumers, id)
	}
	cm.mu.Unlock()

	if !ok {
		return nil // already stopped, or unknown id
	}

	if handle.cancel != nil {
		handle.cancel()
		<-handle.done
	}

	golly.DefaultLogger().Infof("[kafka] consumer stopped (topics=%s group=%s tracker=%v)", handle.topicList(), handle.groupID, trackerLabel(handle.tracker))
	return nil
}

// startConsumer creates the Kafka client and spawns the consumer goroutine.
// The handle gets its own context, derived from the manager's, so it can be
// cancelled independently by unsubscribe without stopping every other
// consumer. Cancelling the manager's own context (via Stop) still cascades
// to every handle, since they're all descendants of it.
func (cm *ConsumerManager) startConsumer(id string, handle *consumerHandle) error {
	// Create Kafka client if not already created
	if handle.client == nil {
		client, err := handle.newClient()
		if err != nil {
			return fmt.Errorf("failed to create client: %w", err)
		}
		handle.client = client
	}

	handle.ctx, handle.cancel = context.WithCancel(cm.ctx)
	handle.workCtx = cm.workCtx

	// Spawn consumer goroutine
	cm.wg.Add(1)
	go func(h *consumerHandle) {
		defer cm.wg.Done()
		defer close(h.done)
		if err := h.run(h.ctx); err != nil && !errors.Is(err, context.Canceled) {
			golly.DefaultLogger().Errorf("[kafka] consumer error (topics=%s group=%s): %v",
				h.topicList(), h.groupID, err)
		}
	}(handle)

	golly.DefaultLogger().Infof("[kafka] consumer started (topics=%s group=%s tracker=%v)", handle.topicList(), handle.groupID, trackerLabel(handle.tracker))
	return nil
}

// createConsumerClient builds a franz-go client configured for consuming.
func createConsumerClient(handle *consumerHandle, config Config) (consumerClient, error) {
	opts := []kgo.Opt{
		kgo.ConsumeTopics(handle.topics...),
		kgo.FetchMaxWait(60 * time.Second),
		kgo.RequestTimeoutOverhead(60 * time.Second),
	}

	// Enable franz-go internal logging at trace level
	if golly.DefaultLogger().Level() == golly.LogLevelTrace {
		opts = append(opts, kgo.WithLogger(
			kgo.BasicLogger(&logWriter{golly.DefaultLogger(), golly.LogLevelTrace}, kgo.LogLevelInfo, nil),
		))
	}

	// Configure consumer group options
	if handle.groupID != "" {
		opts = append(opts,
			kgo.ConsumerGroup(handle.groupID),
			kgo.DisableAutoCommit(),
			kgo.SessionTimeout(30*time.Second),
			kgo.HeartbeatInterval(3*time.Second),
			kgo.RebalanceTimeout(60*time.Second),
		)
	}

	// Configure starting offset position (only applies to new consumer groups)
	switch handle.opts.StartPosition {
	case StartFromLatest:
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	case StartFromEarliest:
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	}

	// Create client using shared factory (handles brokers, auth, TLS).
	// Return a nil interface, not a typed nil, on error.
	client, err := createClient(config, opts...)
	if err != nil {
		return nil, err
	}
	return client, nil
}

// generateSubscriptionID creates a unique ID for a topics+group subscription.
func generateSubscriptionID(topics []string, opts SubscribeOptions) string {
	return strings.Join(topics, ",") + "-" + opts.GroupID
}

type logWriter struct {
	lg    *golly.Logger
	level golly.Level
}

func (w *logWriter) Write(p []byte) (n int, err error) {
	w.lg.Log(w.level, string(p))
	return len(p), nil
}
