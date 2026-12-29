package kafka

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// partitionedBroker is a multi-partition topic. Like franz-go, a client's
// position advances past every record it returns, errored partitions or not,
// and a new client starts each partition at its committed offset, or at
// StartPosition's end if it has none and latest is set.
type partitionedBroker struct {
	mu        sync.Mutex
	logs      [][]*kgo.Record
	errs      []error // per partition; reported on every poll while set
	once      []bool  // clear errs[p] after reporting it once
	committed map[int32]int64
	latest    bool
}

func newPartitionedBroker(partitions int) *partitionedBroker {
	return &partitionedBroker{
		logs:      make([][]*kgo.Record, partitions),
		errs:      make([]error, partitions),
		once:      make([]bool, partitions),
		committed: map[int32]int64{},
	}
}

func (b *partitionedBroker) produce(p int32, n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for range n {
		b.logs[p] = append(b.logs[p], &kgo.Record{Topic: "orders", Partition: p, Offset: int64(len(b.logs[p]))})
	}
}

func (b *partitionedBroker) committedOffset(p int32) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.committed[p]
}

func (b *partitionedBroker) newClient() (consumerClient, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := &partitionedClient{b: b, pos: make([]int, len(b.logs))}
	for p := range c.pos {
		if off, ok := b.committed[int32(p)]; ok {
			c.pos[p] = int(off)
		} else if b.latest {
			c.pos[p] = len(b.logs[p])
		}
	}
	return c, nil
}

type partitionedClient struct {
	b   *partitionedBroker
	pos []int
}

func (c *partitionedClient) PollFetches(ctx context.Context) kgo.Fetches {
	for {
		if err := ctx.Err(); err != nil {
			return kgo.NewErrFetch(err)
		}

		var parts []kgo.FetchPartition
		c.b.mu.Lock()
		for p, log := range c.b.logs {
			part := kgo.FetchPartition{Partition: int32(p), Err: c.b.errs[p]}
			if c.pos[p] < len(log) {
				part.Records = slices.Clone(log[c.pos[p]:])
				c.pos[p] = len(log)
			}
			if c.b.once[p] {
				c.b.errs[p], c.b.once[p] = nil, false
			}
			if part.Err != nil || len(part.Records) > 0 {
				parts = append(parts, part)
			}
		}
		c.b.mu.Unlock()

		if len(parts) > 0 {
			return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "orders", Partitions: parts}}}}
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func (c *partitionedClient) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	for _, r := range rs {
		c.b.committed[r.Partition] = max(c.b.committed[r.Partition], r.Offset+1)
	}
	return nil
}

func (c *partitionedClient) Close() {}

type position struct {
	partition int32
	offset    int64
}

// positionConsumer records each handled position and fails each position in
// failures that many times.
type positionConsumer struct {
	mu       sync.Mutex
	start    StartPosition
	failures map[position]int
	handled  map[int32][]int64
}

func (c *positionConsumer) Handler(_ context.Context, m Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if at := (position{m.Partition, m.Offset}); c.failures[at] > 0 {
		c.failures[at]--
		return errors.New("boom")
	}
	if c.handled == nil {
		c.handled = map[int32][]int64{}
	}
	c.handled[m.Partition] = append(c.handled[m.Partition], m.Offset)
	return nil
}

func (c *positionConsumer) SubscribeOptions() SubscribeOptions {
	return SubscribeOptions{GroupID: "g", StartPosition: c.start}
}

func (c *positionConsumer) offsets(p int32) []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.handled[p])
}

func startPartitionedHandle(t *testing.T, b *partitionedBroker, c Consumer, backoff func(int) time.Duration) *Subscription {
	t.Helper()
	return startPartitionedHandleWith(t, b.newClient, c, backoff)
}

func startPartitionedHandleWith(t *testing.T, newClient func() (consumerClient, error), c Consumer, backoff func(int) time.Duration) *Subscription {
	t.Helper()
	cm := NewConsumerManager(Config{})
	cm.begin()
	cm.running.Store(true)
	t.Cleanup(func() { _ = cm.Stop() })

	h := &consumerHandle{
		consumer:  c,
		opts:      c.SubscribeOptions(),
		topicStr:  "orders",
		groupID:   c.SubscribeOptions().GroupID,
		newClient: newClient,
		backoff:   backoff,
		done:      make(chan struct{}),
	}
	cm.consumers["fake"] = h
	require.NoError(t, cm.startConsumer("fake", h))
	return &Subscription{id: "fake", cm: cm}
}

func noWait(int) time.Duration { return time.Millisecond }

func TestPartitionErrorKeepsHealthyRecords(t *testing.T) {
	b := newPartitionedBroker(2)
	b.errs[0], b.once[0] = kerr.TopicAuthorizationFailed, true
	b.produce(1, 2)
	c := &positionConsumer{}
	sub := startPartitionedHandle(t, b, c, noWait)

	// The next successful commit must not skip anything.
	b.produce(1, 1)

	require.Eventually(t, func() bool { return b.committedOffset(1) == 3 }, 10*time.Second, time.Millisecond)
	require.NoError(t, sub.Stop())
	assert.Equal(t, []int64{0, 1, 2}, c.offsets(1))
}

// A partition can carry records read before the error that ended its fetch.
func TestPartitionErrorKeepsItsOwnRecords(t *testing.T) {
	b := newPartitionedBroker(1)
	b.errs[0], b.once[0] = kerr.CorruptMessage, true
	b.produce(0, 2)
	c := &positionConsumer{}
	sub := startPartitionedHandle(t, b, c, noWait)

	b.produce(0, 1)

	require.Eventually(t, func() bool { return b.committedOffset(0) == 3 }, 10*time.Second, time.Millisecond)
	require.NoError(t, sub.Stop())
	assert.Equal(t, []int64{0, 1, 2}, c.offsets(0))
}

// A partition that fails forever backs off while it is all a poll returns, and
// records from healthy partitions are still handled and reset the backoff.
func TestPermanentPartitionErrorBacksOff(t *testing.T) {
	b := newPartitionedBroker(2)
	b.errs[0] = kerr.TopicAuthorizationFailed
	c := &positionConsumer{}

	retries := make(chan int)
	release := make(chan struct{})
	quit := make(chan struct{})
	sub := startPartitionedHandle(t, b, c, func(n int) time.Duration {
		select {
		case retries <- n:
			<-release
		case <-quit:
			return time.Hour
		}
		return 0
	})

	next := func() int {
		t.Helper()
		select {
		case n := <-retries:
			return n
		case <-time.After(5 * time.Second):
			t.Fatal("no backoff: the poll loop is spinning")
			return 0
		}
	}

	for _, want := range []int{1, 2, 3} {
		assert.Equal(t, want, next())
		if want < 3 {
			release <- struct{}{}
		}
	}

	b.produce(1, 2)
	release <- struct{}{}

	assert.Equal(t, 1, next(), "a poll with records resets the backoff")
	assert.Equal(t, []int64{0, 1}, c.offsets(1))
	assert.EqualValues(t, 2, b.committedOffset(1))
	assert.Zero(t, b.committedOffset(0))

	close(quit)
	release <- struct{}{}
	require.NoError(t, sub.Stop())
}

// A handler error leaves the rest of the fetch, in every partition, to be
// redelivered - including partitions the group has never committed, which
// would otherwise restart at StartPosition.
func TestHandlerErrorRedeliversEveryPartition(t *testing.T) {
	for name, start := range map[string]StartPosition{"default": StartFromDefault, "latest": StartFromLatest} {
		for failName, fail := range map[string]position{"first record": {0, 0}, "mid partition": {0, 1}, "later partition": {1, 0}} {
			t.Run(name+"/"+failName, func(t *testing.T) {
				b := newPartitionedBroker(3)
				b.latest = start == StartFromLatest
				c := &positionConsumer{start: start, failures: map[position]int{fail: 2}}

				// Produce once the first client has taken its positions.
				ready := make(chan struct{})
				var once sync.Once
				first := b.newClient
				sub := startPartitionedHandleWith(t, func() (consumerClient, error) {
					cl, err := first()
					once.Do(func() { close(ready) })
					return cl, err
				}, c, noWait)
				<-ready
				b.mu.Lock()
				for p := range b.logs {
					for i := range 3 {
						b.logs[p] = append(b.logs[p], &kgo.Record{Topic: "orders", Partition: int32(p), Offset: int64(i)})
					}
				}
				b.mu.Unlock()

				require.Eventually(t, func() bool {
					return b.committedOffset(0) == 3 && b.committedOffset(1) == 3 && b.committedOffset(2) == 3
				}, 5*time.Second, time.Millisecond)
				require.NoError(t, sub.Stop())

				for p := range int32(3) {
					assert.Equal(t, []int64{0, 1, 2}, c.offsets(p), "partition %d", p)
				}
			})
		}
	}
}

func TestPollErrors(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	withRecords := kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "orders", Partitions: []kgo.FetchPartition{
		{Partition: 0, Err: kerr.TopicAuthorizationFailed},
		{Partition: 1, Records: []*kgo.Record{{Partition: 1}}},
	}}}}}

	for name, tc := range map[string]struct {
		ctx     context.Context
		fetches kgo.Fetches
		records int
		err     error
	}{
		"client closed":        {context.Background(), kgo.NewErrFetch(kgo.ErrClientClosed), 0, kgo.ErrClientClosed},
		"context cancelled":    {cancelled, kgo.NewErrFetch(context.Canceled), 0, context.Canceled},
		"poll timeout":         {context.Background(), kgo.NewErrFetch(context.DeadlineExceeded), 0, nil},
		"partition error only": {context.Background(), kgo.NewErrFetch(kerr.TopicAuthorizationFailed), 0, kerr.TopicAuthorizationFailed},
		"error and records":    {context.Background(), withRecords, 1, nil},
	} {
		t.Run(name, func(t *testing.T) {
			h := &consumerHandle{client: staticClient{tc.fetches}}
			fetches, err := h.poll(tc.ctx)
			assert.ErrorIs(t, err, tc.err)
			assert.Equal(t, tc.records, fetches.NumRecords())
		})
	}
}
