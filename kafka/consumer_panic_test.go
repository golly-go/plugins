package kafka

import (
	"bytes"
	"context"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golly-go/golly"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLogs(t *testing.T) *syncBuffer {
	buf := &syncBuffer{}
	golly.DefaultLogger().SetOutput(buf)
	t.Cleanup(func() { golly.DefaultLogger().SetOutput(os.Stderr) })
	return buf
}

// crashingConsumer runs crash the first time it sees at.
type crashingConsumer struct {
	positionConsumer
	group   string
	at      position
	crash   func(Message)
	crashed atomic.Bool
}

func (c *crashingConsumer) Handler(ctx context.Context, m Message) error {
	if (position{m.Partition, m.Offset}) == c.at && c.crashed.CompareAndSwap(false, true) {
		c.crash(m)
	}
	return c.positionConsumer.Handler(ctx, m)
}

func (c *crashingConsumer) SubscribeOptions() SubscribeOptions {
	return SubscribeOptions{GroupID: c.group}
}

var handlerCrashes = map[string]func(Message){
	"panic":  func(Message) { panic("kaboom") },
	"goexit": func(Message) { runtime.Goexit() },
}

func TestHandlerCrashIsRetriedLikeAnError(t *testing.T) {
	for name, crash := range handlerCrashes {
		t.Run(name, func(t *testing.T) {
			b := newPartitionedBroker(2)
			b.produce(0, 3)
			b.produce(1, 2)
			c := &crashingConsumer{group: "g", at: position{0, 1}, crash: crash}

			var mu sync.Mutex
			var retries []int
			var atBackoff []int64
			sub := startPartitionedHandle(t, b, c, func(n int) time.Duration {
				mu.Lock()
				defer mu.Unlock()
				retries = append(retries, n)
				atBackoff = []int64{b.committedOffset(0), b.committedOffset(1)}
				return time.Millisecond
			})

			require.Eventually(t, func() bool { return b.committedOffset(0) == 3 && b.committedOffset(1) == 2 }, 5*time.Second, time.Millisecond)
			require.NoError(t, sub.Stop())

			assert.Equal(t, []int64{0, 1, 2}, c.offsets(0))
			assert.Equal(t, []int64{0, 1}, c.offsets(1))
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, []int{0}, retries)
			assert.Equal(t, []int64{1, 0}, atBackoff, "only the records before the crash are committed")
		})
	}
}

// Without a group there is nothing to commit: the restart resumes from
// StartPosition, as after an error.
func TestHandlerCrashWithoutGroupRestarts(t *testing.T) {
	for name, crash := range handlerCrashes {
		t.Run(name, func(t *testing.T) {
			b := newPartitionedBroker(1)
			b.produce(0, 3)
			c := &crashingConsumer{at: position{0, 1}, crash: crash}
			sub := startPartitionedHandle(t, b, c, noWait)

			require.Eventually(t, func() bool { return len(c.offsets(0)) == 4 }, 5*time.Second, time.Millisecond)
			require.NoError(t, sub.Stop())

			assert.Equal(t, []int64{0, 0, 1, 2}, c.offsets(0))
			assert.Zero(t, b.committedOffset(0))
		})
	}
}

func TestHandlerPanicIsLoggedWithoutPayload(t *testing.T) {
	for name, tc := range map[string]struct {
		crash func(Message)
		want  string
	}{
		"string":  {func(Message) { panic("kaboom") }, "kaboom"},
		"message": {func(m Message) { panic(m) }, "kafka.Message"},
		"bytes":   {func(m Message) { panic(m.Value) }, "[]uint8"},
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			b := newPartitionedBroker(1)
			b.logs[0] = []*kgo.Record{{Topic: "orders", Value: []byte("s3cr3t")}}
			c := &crashingConsumer{group: "billing", crash: tc.crash}
			sub := startPartitionedHandle(t, b, c, noWait)

			require.Eventually(t, func() bool { return b.committedOffset(0) == 1 }, 5*time.Second, time.Millisecond)
			require.NoError(t, sub.Stop())

			out := logs.String()
			for _, want := range []string{"handler panic", "topic=orders", "partition=0", "offset=0", "billing", "consumer_panic_test.go", tc.want} {
				assert.Contains(t, out, want)
			}
			assert.NotContains(t, out, "s3cr3t")
			assert.NotContains(t, out, "115 51 99", "payload printed as bytes")
		})
	}
}

func TestHandlerPanicLeavesOtherSubscriptionsRunning(t *testing.T) {
	bad, good := newPartitionedBroker(1), newPartitionedBroker(1)
	bad.produce(0, 1)
	always := &positionConsumer{failures: map[position]int{}}
	panicking := &crashingConsumer{group: "g", crash: func(Message) { panic("kaboom") }}
	startPartitionedHandle(t, bad, panicking, func(int) time.Duration { return time.Hour })
	startPartitionedHandle(t, good, always, noWait)

	require.Eventually(t, panicking.crashed.Load, 5*time.Second, time.Millisecond)
	good.produce(0, 2)
	require.Eventually(t, func() bool { return good.committedOffset(0) == 2 }, 5*time.Second, time.Millisecond)
	assert.Zero(t, bad.committedOffset(0))
}

// crashingClient runs crash on the first call of the named method.
type crashingClient struct {
	consumerClient
	on      string
	crashed *atomic.Bool
	crash   func()
}

func (c crashingClient) maybeCrash(method string) {
	if method == c.on && c.crashed.CompareAndSwap(false, true) {
		c.crash()
	}
}

func (c crashingClient) PollFetches(ctx context.Context) kgo.Fetches {
	c.maybeCrash("poll")
	return c.consumerClient.PollFetches(ctx)
}

func (c crashingClient) CommitRecords(ctx context.Context, rs ...*kgo.Record) error {
	c.maybeCrash("commit")
	return c.consumerClient.CommitRecords(ctx, rs...)
}

func (c crashingClient) Close() {
	c.maybeCrash("close")
	c.consumerClient.Close()
}

// A panic or Goexit anywhere else in the consumer restarts the subscription
// rather than ending it.
func TestCrashOutsideHandlerRestarts(t *testing.T) {
	crashes := map[string]func(){
		"panic":  func() { panic("kaboom") },
		"goexit": runtime.Goexit,
	}
	for _, on := range []string{"new client", "poll", "commit", "close"} {
		for name, crash := range crashes {
			t.Run(on+"/"+name, func(t *testing.T) {
				logs := captureLogs(t)
				b := newPartitionedBroker(1)
				b.produce(0, 2)
				c := &positionConsumer{}
				if on == "close" { // only closed once a handler fails
					c.failures = map[position]int{{0, 0}: 1}
				}

				crashed := &atomic.Bool{}
				var clients atomic.Int32
				newClient := func() (consumerClient, error) {
					// startConsumer creates the first client itself.
					if clients.Add(1) == 2 && on == "new client" && crashed.CompareAndSwap(false, true) {
						crash()
					}
					cl, err := b.newClient()
					return crashingClient{cl, on, crashed, crash}, err
				}
				if on == "new client" {
					c.failures = map[position]int{{0, 0}: 1}
				}
				sub := startPartitionedHandleWith(t, newClient, c, noWait)

				require.Eventually(t, func() bool { return b.committedOffset(0) == 2 }, 5*time.Second, time.Millisecond)
				require.NoError(t, sub.Stop())
				assert.True(t, crashed.Load())
				assert.Equal(t, []int64{0, 1}, c.offsets(0)[len(c.offsets(0))-2:])
				assert.Contains(t, logs.String(), "consumer crashed, restarting")
			})
		}
	}
}
