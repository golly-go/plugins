package kafka

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golly-go/golly"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

type detachKey struct{}

// deliveries records what franz-go reports for each record it lets go of.
// Hooks run before Flush returns, on one goroutine.
type deliveries struct {
	values []any
	errs   []error
}

func (d *deliveries) OnProduceRecordUnbuffered(r *kgo.Record, err error) {
	d.values = append(d.values, r.Context.Value(detachKey{}))
	d.errs = append(d.errs, err)
}

func TestPublishSurvivesCancelledContext(t *testing.T) {
	const topic = "orders"

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)

	// The long linger holds records in the buffer until Flush, so every context
	// is cancelled before its record is sent.
	seen := &deliveries{}
	client, err := createClient(Config{Brokers: cluster.ListenAddrs(), EnableProducer: true, RequiredAcks: AckAll},
		kgo.ProducerLinger(time.Minute), kgo.WithHooks(seen))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	p := NewProducer(client, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	request := func(v string) (context.Context, context.CancelFunc) {
		return context.WithCancel(context.WithValue(context.Background(), detachKey{}, v))
	}

	// Each record is flushed on its own: franz-go judges a whole batch by its
	// first record's context.
	var want []any
	sent := func(v string) {
		want = append(want, v)
		require.NoError(t, p.Flush(ctx))
	}
	publish := func(c context.Context, end context.CancelFunc, v string) {
		require.NoError(t, p.Publish(c, topic, v))
		end()
		sent(v)
	}

	for i := range 3 {
		v := fmt.Sprintf("after-%d", i)
		c, end := request(v)
		publish(c, end, v)
	}

	c, end := request("before")
	end()
	publish(c, end, "before")

	c, end = request("golly")
	publish(golly.WithValue(golly.NewContext(c), detachKey{}, "golly"), end, "golly")

	// A caller that set record.Context itself.
	c, end = request("record")
	p.PublishRaw(context.Background(), topic, &kgo.Record{Value: []byte(`"record"`), Context: c})
	end()
	sent("record")

	require.Len(t, seen.errs, len(want))
	for i, err := range seen.errs {
		assert.NoError(t, err, "record %v", want[i])
	}
	require.False(t, t.Failed())
	assert.Equal(t, want, seen.values, "context values")

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	t.Cleanup(consumer.Close)

	var got []string
	for len(got) < len(want) {
		fetches := consumer.PollFetches(ctx)
		require.NoError(t, fetches.Err())
		fetches.EachRecord(func(r *kgo.Record) { got = append(got, string(r.Value)) })
	}
	for i, v := range want {
		assert.Equal(t, fmt.Sprintf("%q", v), got[i])
	}
}

// An uncancellable context, as eventsource passes, costs nothing extra.
func TestDetachAllocs(t *testing.T) {
	values := context.WithValue(context.Background(), detachKey{}, "v")

	for name, ctx := range map[string]context.Context{
		"background":     context.Background(),
		"nil":            nil,
		"values":         values,
		"golly detached": golly.NewContext(values).Detach(),
		"without cancel": context.WithoutCancel(values),
	} {
		t.Run(name, func(t *testing.T) {
			var got context.Context
			allocs := testing.AllocsPerRun(100, func() { got = detach(ctx) })
			assert.Zero(t, allocs)
			assert.Equal(t, ctx, got)
		})
	}
}
