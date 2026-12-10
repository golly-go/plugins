package eventsource

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golly-go/golly"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestProjection implements the Projection interface.
// It embeds ProjectionBase for position tracking and
// tracks how many events it handled, optionally returning an error once.
type TestProjection struct {
	ProjectionBase

	id                string
	handledCount      int64 // Change to int64 to match test expectations
	failOnEventNumber int64
	eventCounter      int64
	aggregates        []string
	events            []string
}

func (tp *TestProjection) AggregateTypes() []string { return tp.aggregates }
func (tp *TestProjection) EventTypes() []string     { return tp.events }
func (tp *TestProjection) Topics() []string         { return tp.events }

func (tp *TestProjection) HandleEvent(ctx context.Context, evt Event) error {
	current := atomic.AddInt64(&tp.eventCounter, 1)
	if tp.failOnEventNumber > 0 && current == tp.failOnEventNumber {
		return fmt.Errorf("simulated error on event #%d", current)
	}

	atomic.AddInt64(&tp.handledCount, 1)
	return nil
}

type noOpProjection struct {
	ProjectionBase
}

func (p *noOpProjection) HandleEvent(ctx context.Context, evt Event) error { return nil }
func (p *noOpProjection) Reset(ctx context.Context) error                  { return nil }
func (p *noOpProjection) Topics() []string                                 { return nil }

var _ Projection = (*TestProjection)(nil)

// Optional convenience if you want an ID (instead of ObjectPath)
func (tp *TestProjection) ID() string { return tp.id }

func (tp *TestProjection) handled() int64 {
	return atomic.LoadInt64(&tp.handledCount)
}

func TestProjectionManager_Get(t *testing.T) {

	tests := []struct {
		name        string
		key         string
		setup       func(*ProjectionManager)
		expectedErr bool
	}{
		{
			name: "Get a projection that exists",
			key:  "proj1",
			setup: func(pm *ProjectionManager) {
				proj := &TestProjection{id: "proj1"}
				pm.Register(proj)
			},
			expectedErr: false,
		},
		{
			name:        "Get a projection that does not exist",
			key:         "proj2",
			setup:       func(pm *ProjectionManager) {},
			expectedErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm := NewProjectionManager()
			tt.setup(pm)

			proj, err := pm.Get(tt.key)
			if tt.expectedErr {
				require.Error(t, err)
				assert.Nil(t, proj)
				return
			}

			require.NoError(t, err)
			assert.NotNil(t, proj)
		})
	}
}

func TestProjectionManager_RunToEnd(t *testing.T) {
	tests := []struct {
		name          string
		setup         func(*testing.T, *ProjectionManager, *Engine) string // returns projID
		expectedPos   int64
		expectedCount int
		expectErr     bool
		errContains   string
	}{
		{
			name: "Error_in_first_projection's_HandleEvent",
			setup: func(t *testing.T, pm *ProjectionManager, eng *Engine) string {
				proj := &TestProjection{
					id:                "proj1",
					failOnEventNumber: 1,
				}
				pm.Register(proj)
				// Add test event to store
				require.NoError(t, eng.store.Save(context.Background(), &Event{GlobalVersion: 1}, &Event{GlobalVersion: 2}))
				return proj.ID()
			},
			expectedPos:   0, // Position stays at initial 0 when error occurs
			expectedCount: 0,
			expectErr:     true,
			errContains:   "simulated error on event #1",
		},
		{
			name: "Successful_processing",
			setup: func(t *testing.T, pm *ProjectionManager, eng *Engine) string {
				proj := &TestProjection{id: "proj2"}
				pm.Register(proj)
				// Add multiple events to store
				require.NoError(t, eng.store.Save(context.Background(),
					&Event{GlobalVersion: 1},
					&Event{GlobalVersion: 2},
				))
				return proj.ID()
			},
			expectedPos:   2,
			expectedCount: 2,
		},
		{
			name: "Projection_not_found",
			setup: func(t *testing.T, pm *ProjectionManager, eng *Engine) string {
				return "nonexistent"
			},
			expectedPos:   0,
			expectedCount: 0,
			expectErr:     true,
			errContains:   "projection not found",
		},
		{
			name: "Empty_event_store",
			setup: func(t *testing.T, pm *ProjectionManager, eng *Engine) string {
				proj := &TestProjection{id: "proj3"}
				pm.Register(proj)
				return proj.ID()
			},
			expectedPos:   0, // Position stays at initial 0 when no events to process
			expectedCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm := NewProjectionManager()
			eng := NewEngine(WithStore(&InMemoryStore{}))

			projID := tt.setup(t, pm, eng)
			ctx := golly.NewContext(context.Background())

			err := pm.RunToEnd(ctx, eng, projID)

			if tt.expectErr {
				require.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
			} else {
				assert.NoError(t, err)
			}

			if proj, ok := pm.projections[projID]; ok {
				assert.Equal(t, int64(tt.expectedPos), proj.Position(ctx), "proj final position")
				assert.Equal(t, int64(tt.expectedCount), proj.(*TestProjection).handled(), "proj handled count")
			}
		})
	}
}

func TestProjectionManager_Rebuild(t *testing.T) {
	type scenario struct {
		name          string
		projName      string
		events        []Event
		failOnEvent   int64
		expectErr     bool
		errContains   string
		finalPosition int64
		handled       int64
	}

	cases := []scenario{
		{
			name:          "Rebuild from empty store",
			projName:      "projA",
			finalPosition: -1,
			handled:       0,
		},
		{
			name:          "Rebuild with multiple events",
			projName:      "projB",
			events:        []Event{{GlobalVersion: 1}, {GlobalVersion: 2}, {GlobalVersion: 3}},
			finalPosition: 3,
			handled:       3,
		},
		{
			name:          "HandleEvent error on first event",
			projName:      "projC",
			events:        []Event{{GlobalVersion: 5}, {GlobalVersion: 6}},
			failOnEvent:   1,
			expectErr:     true,
			errContains:   "simulated error on event #1",
			finalPosition: -1,
			handled:       0,
		},
		{
			name:        "Projection not registered",
			projName:    "unknown",
			expectErr:   true,
			errContains: "projection unknown not found",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := golly.NewContext(context.Background())

			// 1) Setup store & engine
			store := &InMemoryStore{}
			for _, evt := range c.events {
				_ = store.Save(context.Background(), &evt)
			}
			eng := NewEngine(WithStore(store))

			// 2) ProjectionManager + optional registration
			pm := NewProjectionManager()
			var proj *TestProjection
			if c.projName != "unknown" {
				proj = &TestProjection{id: c.projName}
				proj.failOnEventNumber = c.failOnEvent
				pm.Register(proj)
			}

			// 3) Rebuild
			err := pm.Rebuild(ctx, eng, c.projName)

			// 4) Check for error
			if c.expectErr {
				require.Error(t, err)
				if c.errContains != "" {
					assert.Contains(t, err.Error(), c.errContains)
				}
			} else {
				assert.NoError(t, err)
			}

			// 5) Validate final state if we have a real projection
			if proj != nil {
				assert.Equal(t, c.finalPosition, proj.Position(ctx), "final position mismatch")
				assert.Equal(t, c.handled, proj.handled(), "handled mismatch")
			}
		})
	}
}

func TestProjectionManager_List(t *testing.T) {
	t.Run("Empty manager", func(t *testing.T) {
		pm := NewProjectionManager()

		var count int
		for range pm.List() {
			count++
		}

		assert.Equal(t, 0, count, "Empty manager should have no projections")
	})

	t.Run("Single projection", func(t *testing.T) {
		pm := NewProjectionManager()
		proj := &TestProjection{id: "test1"}
		pm.Register(proj)

		var count int
		var ids []string
		var projections []Projection
		for id, p := range pm.List() {
			count++
			ids = append(ids, id)
			projections = append(projections, p)
		}

		assert.Equal(t, 1, count, "Should have one projection")
		assert.NotNil(t, projections[0], "Projection should not be nil")
		assert.NotEmpty(t, ids[0], "ID should not be empty")
	})

	t.Run("Multiple projections", func(t *testing.T) {
		pm := NewProjectionManager()
		proj1 := &TestProjection{id: "test1"}
		proj2 := &TestProjection{id: "test2"}
		proj3 := &noOpProjection{}

		pm.Register(proj1, proj2, proj3)

		var count int
		ids := make(map[string]bool)
		for id := range pm.List() {
			count++
			ids[id] = true
		}

		assert.Equal(t, 3, count, "Should have three projections")
		assert.Equal(t, 3, len(ids), "Should have three unique IDs")
	})

	t.Run("Early break", func(t *testing.T) {
		pm := NewProjectionManager()
		pm.Register(
			&TestProjection{id: "test1"},
			&TestProjection{id: "test2"},
			&TestProjection{id: "test3"},
		)

		var count int
		for range pm.List() {
			count++
			if count == 2 {
				break // Test early termination
			}
		}

		assert.Equal(t, 2, count, "Should stop after second item")
	})

	t.Run("Concurrent safety", func(t *testing.T) {
		pm := NewProjectionManager()
		pm.Register(
			&TestProjection{id: "test1"},
			&TestProjection{id: "test2"},
		)

		// Start iteration
		iter := pm.List()

		// Register another projection while iterating (shouldn't panic)
		pm.Register(&TestProjection{id: "test999"})

		var count int
		for range iter {
			count++
		}

		// Original snapshot should have 2 items, not affected by concurrent registration
		assert.Equal(t, 2, count, "Iterator should use snapshot from List() call time")
	})

	t.Run("Iteration with IDs and types", func(t *testing.T) {
		pm := NewProjectionManager()

		testProj := &TestProjection{id: "test1"}
		noOpProj := &noOpProjection{}

		pm.Register(testProj, noOpProj)

		var testProjCount, noOpProjCount int
		ids := make(map[string]Projection)
		for id, proj := range pm.List() {
			ids[id] = proj
			switch proj.(type) {
			case *TestProjection:
				testProjCount++
			case *noOpProjection:
				noOpProjCount++
			}
		}

		assert.Equal(t, 1, testProjCount, "Should have one TestProjection")
		assert.Equal(t, 1, noOpProjCount, "Should have one noOpProjection")
		assert.Equal(t, 2, len(ids), "Should have two ID-projection pairs")

		// Verify we can access projections by their IDs
		for id, proj := range ids {
			assert.NotEmpty(t, id, "ID should not be empty")
			assert.NotNil(t, proj, "Projection should not be nil")
		}
	})
}

func setEventHandlers(pm *ProjectionManager, key string, hs ...ProjectionHandler) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	next := pm.index.Load().clone()
	next.events[key] = hs
	pm.index.Store(next)
}

func setTopicHandlers(pm *ProjectionManager, key string, hs ...ProjectionHandler) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	next := pm.index.Load().clone()
	next.topics[key] = hs
	pm.index.Store(next)
}

func TestProjectionManager_handleEvent(t *testing.T) {
	ctx := context.Background()

	t.Run("Routes to event type handlers", func(t *testing.T) {
		pm := NewProjectionManager()
		var called bool
		handler := func(ctx context.Context, evt Event) error {
			called = true
			return nil
		}
		setEventHandlers(pm, "UserCreated", handler)

		pm.handleEvent(ctx, Event{Type: "UserCreated", Topic: "user"})
		assert.True(t, called)
	})

	t.Run("Routes to topic handlers", func(t *testing.T) {
		pm := NewProjectionManager()
		var called bool
		handler := func(ctx context.Context, evt Event) error {
			called = true
			return nil
		}
		setTopicHandlers(pm, "user", handler)

		pm.handleEvent(ctx, Event{Type: "UserCreated", Topic: "user"})
		assert.True(t, called)
	})

	t.Run("Routes to both event and topic handlers", func(t *testing.T) {
		pm := NewProjectionManager()
		var eventCalls, topicCalls int

		eventHandler := func(ctx context.Context, evt Event) error {
			eventCalls++
			return nil
		}
		topicHandler := func(ctx context.Context, evt Event) error {
			topicCalls++
			return nil
		}

		setEventHandlers(pm, "UserCreated", eventHandler)
		setTopicHandlers(pm, "user", topicHandler)

		pm.handleEvent(ctx, Event{Type: "UserCreated", Topic: "user"})
		assert.Equal(t, 1, eventCalls)
		assert.Equal(t, 1, topicCalls)
	})

	t.Run("No handlers matched", func(t *testing.T) {
		pm := NewProjectionManager()
		setEventHandlers(pm, "OtherEvent",
			func(ctx context.Context, evt Event) error { return nil },
		)

		// Should not panic
		pm.handleEvent(ctx, Event{Type: "UserCreated", Topic: "user"})
	})

	t.Run("Multiple handlers for same event type", func(t *testing.T) {
		pm := NewProjectionManager()
		var calls int

		handler1 := func(ctx context.Context, evt Event) error {
			calls++
			return nil
		}
		handler2 := func(ctx context.Context, evt Event) error {
			calls++
			return nil
		}

		setEventHandlers(pm, "UserCreated", handler1, handler2)

		pm.handleEvent(ctx, Event{Type: "UserCreated", Topic: "user"})
		assert.Equal(t, 2, calls)
	})

	t.Run("Handler error does not stop other handlers", func(t *testing.T) {
		pm := NewProjectionManager()
		var calls int

		handler1 := func(ctx context.Context, evt Event) error {
			calls++
			return errors.New("handler1 failed")
		}
		handler2 := func(ctx context.Context, evt Event) error {
			calls++
			return nil
		}

		setEventHandlers(pm, "UserCreated", handler1, handler2)

		pm.handleEvent(ctx, Event{Type: "UserCreated", Topic: "user"})
		assert.Equal(t, 2, calls, "Both handlers should be called despite error")
	})

	t.Run("Concurrent handleEvent calls are safe", func(t *testing.T) {
		pm := NewProjectionManager()
		var calls atomic.Int64

		handler := func(ctx context.Context, evt Event) error {
			calls.Add(1)
			time.Sleep(time.Millisecond)
			return nil
		}

		setEventHandlers(pm, "UserCreated", handler)

		var wg sync.WaitGroup
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				pm.handleEvent(ctx, Event{Type: "UserCreated", Topic: "user"})
			}()
		}

		wg.Wait()
		assert.Equal(t, int64(10), calls.Load())
	})
}

// Benchmarks

func BenchmarkProjectionManager_handleEvent_SingleEventHandler(b *testing.B) {
	pm := NewProjectionManager()
	handler := func(ctx context.Context, evt Event) error { return nil }
	setEventHandlers(pm, "UserCreated", handler)

	evt := Event{Type: "UserCreated", Topic: "user"}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pm.handleEvent(ctx, evt)
	}
}

func BenchmarkProjectionManager_handleEvent_SingleTopicHandler(b *testing.B) {
	pm := NewProjectionManager()
	handler := func(ctx context.Context, evt Event) error { return nil }
	setTopicHandlers(pm, "user", handler)

	evt := Event{Type: "UserCreated", Topic: "user"}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pm.handleEvent(ctx, evt)
	}
}

func BenchmarkProjectionManager_handleEvent_MultipleHandlers(b *testing.B) {
	pm := NewProjectionManager()
	handler := func(ctx context.Context, evt Event) error { return nil }

	setEventHandlers(pm, "UserCreated", handler, handler, handler)
	setTopicHandlers(pm, "user", handler, handler)

	evt := Event{Type: "UserCreated", Topic: "user"}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pm.handleEvent(ctx, evt)
	}
}

func BenchmarkProjectionManager_handleEvent_NoMatch(b *testing.B) {
	pm := NewProjectionManager()
	handler := func(ctx context.Context, evt Event) error { return nil }
	setEventHandlers(pm, "OtherEvent", handler)
	setTopicHandlers(pm, "other", handler)

	evt := Event{Type: "UserCreated", Topic: "user"}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pm.handleEvent(ctx, evt)
	}
}

func BenchmarkProjectionManager_handleEvent_Parallel(b *testing.B) {
	pm := NewProjectionManager()
	handler := func(ctx context.Context, evt Event) error { return nil }
	setEventHandlers(pm, "UserCreated", handler)

	evt := Event{Type: "UserCreated", Topic: "user"}
	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			pm.handleEvent(ctx, evt)
		}
	})
}

// withDefaultProjectionWorkers temporarily overrides the package-level default
// worker count for the duration of the test, restoring the prior value on cleanup.
func withDefaultProjectionWorkers(t *testing.T, n int) {
	t.Helper()
	prev := DefaultProjectionWorkers()
	SetDefaultProjectionWorkers(n)
	t.Cleanup(func() { SetDefaultProjectionWorkers(prev) })
}

// withDefaultProjectionBufferSize temporarily overrides the package-level default
// total buffer size for the duration of the test, restoring the prior value on cleanup.
func withDefaultProjectionBufferSize(t *testing.T, n int) {
	t.Helper()
	prev := DefaultProjectionBufferSize()
	SetDefaultProjectionBufferSize(n)
	t.Cleanup(func() { SetDefaultProjectionBufferSize(prev) })
}

func TestSetDefaultProjectionWorkers(t *testing.T) {
	prev := DefaultProjectionWorkers()
	t.Cleanup(func() { SetDefaultProjectionWorkers(prev) })

	tests := []struct {
		name     string
		set      int
		expected int
	}{
		{name: "positive value is stored as-is", set: 4, expected: 4},
		{name: "one is the floor", set: 1, expected: 1},
		{name: "zero is clamped to 1", set: 0, expected: 1},
		{name: "negative is clamped to 1", set: -5, expected: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			SetDefaultProjectionWorkers(tt.set)
			assert.Equal(t, tt.expected, DefaultProjectionWorkers())
		})
	}
}

func TestSetDefaultProjectionBufferSize(t *testing.T) {
	prev := DefaultProjectionBufferSize()
	t.Cleanup(func() { SetDefaultProjectionBufferSize(prev) })

	tests := []struct {
		name     string
		set      int
		expected int
	}{
		{name: "positive value is stored as-is", set: 2000, expected: 2000},
		{name: "one is the floor", set: 1, expected: 1},
		{name: "zero is clamped to 1", set: 0, expected: 1},
		{name: "negative is clamped to 1", set: -100, expected: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			SetDefaultProjectionBufferSize(tt.set)
			assert.Equal(t, tt.expected, DefaultProjectionBufferSize())
		})
	}
}

func TestDefaultProjectionWorkersAndBufferSize_InitialValues(t *testing.T) {
	// Sanity check the documented, backwards-compatible defaults (8 workers,
	// 1000 total buffer) in a fresh process — guards against silently
	// changing the out-of-the-box behavior existing callers depend on.
	assert.Equal(t, initialProjectionWorkers, DefaultProjectionWorkers())
	assert.Equal(t, initialProjectionBufferSize, DefaultProjectionBufferSize())
}

func TestNewProjectionManagerWithConfig(t *testing.T) {
	tests := []struct {
		name                 string
		workers              int
		totalBuffer          int
		expectedNumWorkers   int
		expectedPerWorkerCap int
	}{
		{
			name:                 "distributes buffer evenly above the floor",
			workers:              4,
			totalBuffer:          2000,
			expectedNumWorkers:   4,
			expectedPerWorkerCap: 500,
		},
		{
			name:                 "floors small per-worker share to minProjectionWorkerBuffer",
			workers:              100,
			totalBuffer:          1000,
			expectedNumWorkers:   100,
			expectedPerWorkerCap: minProjectionWorkerBuffer,
		},
		{
			name:                 "zero workers clamped to 1",
			workers:              0,
			totalBuffer:          1000,
			expectedNumWorkers:   1,
			expectedPerWorkerCap: 1000,
		},
		{
			name:                 "negative workers clamped to 1",
			workers:              -3,
			totalBuffer:          1000,
			expectedNumWorkers:   1,
			expectedPerWorkerCap: 1000,
		},
		{
			name:                 "zero buffer clamped to 1, still floored per worker",
			workers:              2,
			totalBuffer:          0,
			expectedNumWorkers:   2,
			expectedPerWorkerCap: minProjectionWorkerBuffer,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm := NewProjectionManagerWithConfig(tt.workers, tt.totalBuffer)
			require.NotNil(t, pm)

			assert.Equal(t, tt.expectedNumWorkers, pm.numWorkers)
			require.Len(t, pm.workers, tt.expectedNumWorkers)
			for i, ch := range pm.workers {
				assert.Equalf(t, tt.expectedPerWorkerCap, cap(ch), "worker %d buffer capacity", i)
			}
		})
	}
}

func TestNewProjectionManagerWithWorkers_UsesDefaultBufferSize(t *testing.T) {
	withDefaultProjectionBufferSize(t, 4000)

	pm := NewProjectionManagerWithWorkers(4)

	assert.Equal(t, 4, pm.numWorkers)
	for _, ch := range pm.workers {
		assert.Equal(t, 1000, cap(ch))
	}
}

func TestNewProjectionManager_UsesCurrentDefaults(t *testing.T) {
	withDefaultProjectionWorkers(t, 3)
	withDefaultProjectionBufferSize(t, 3000)

	pm := NewProjectionManager()

	assert.Equal(t, 3, pm.numWorkers)
	require.Len(t, pm.workers, 3)
	for _, ch := range pm.workers {
		assert.Equal(t, 1000, cap(ch))
	}
}

// gatedProjection counts handled events. The first event of type "gate"
// signals entered and waits for release, then runs onGate with its ctx.
type gatedProjection struct {
	ProjectionBase

	entered chan struct{}
	release chan struct{}
	onGate  func(ctx context.Context)
	handled atomic.Int64
}

func newGatedProjection() *gatedProjection {
	return &gatedProjection{entered: make(chan struct{}), release: make(chan struct{})}
}

func (p *gatedProjection) Topics() []string { return nil }

func (p *gatedProjection) HandleEvent(ctx context.Context, evt Event) error {
	if evt.Type == "gate" {
		close(p.entered)
		<-p.release
		if p.onGate != nil {
			p.onGate(ctx)
		}
	}
	p.handled.Add(1)
	return nil
}

// fillQueue dispatches events until the single worker's queue is full.
func fillQueue(pm *ProjectionManager) int {
	n := cap(pm.workers[0]) - len(pm.workers[0])
	for range n {
		pm.dispatch(context.Background(), Event{Type: "fill", AggregateID: "a"})
	}
	return n
}

func TestProjectionManager_FullQueueAppliesBackpressure(t *testing.T) {
	pm := NewProjectionManagerWithConfig(1, 1)
	proj := newGatedProjection()
	pm.Register(proj)
	pm.Start()

	pm.dispatch(context.Background(), Event{Type: "gate", AggregateID: "a"})
	<-proj.entered
	filled := fillQueue(pm)

	overflow := make(chan struct{})
	go func() {
		pm.dispatch(context.Background(), Event{Type: "overflow", AggregateID: "a"})
		close(overflow)
	}()

	close(proj.release)
	<-overflow
	pm.Stop()

	assert.Equal(t, int64(filled+2), proj.handled.Load(), "the overflow event waits for room instead of being dropped")
}

func TestProjectionManager_NestedDispatchOnFullQueueDoesNotBlock(t *testing.T) {
	pm := NewProjectionManagerWithConfig(1, 1)
	proj := newGatedProjection()
	proj.onGate = func(ctx context.Context) {
		// The handler's own queue is full; blocking here would deadlock.
		pm.dispatch(ctx, Event{Type: "nested", AggregateID: "a"})
	}
	pm.Register(proj)
	pm.Start()

	pm.dispatch(context.Background(), Event{Type: "gate", AggregateID: "a"})
	<-proj.entered
	filled := fillQueue(pm)

	close(proj.release)
	pm.Stop()

	assert.Equal(t, int64(filled+1), proj.handled.Load(), "the nested event is dropped, everything else is handled")
}

func TestProjectionManager_NoEventIsStrandedByStop(t *testing.T) {
	pm := NewProjectionManagerWithConfig(4, 1)
	proj := &noOpProjection{}
	pm.Register(proj)
	pm.Start()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 200 {
				pm.dispatch(context.Background(), Event{Type: "e", AggregateID: fmt.Sprintf("%d-%d", i, j)})
			}
		}()
	}

	pm.Stop()
	wg.Wait()

	for i, ch := range pm.workers {
		assert.Zero(t, len(ch), "worker %d has events queued after Stop", i)
	}
}
