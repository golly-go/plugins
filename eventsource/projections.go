package eventsource

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"
	"sync/atomic"

	"github.com/golly-go/golly"
)

const (
	projectionBatchSize = 100

	// initialProjectionWorkers is the value used while defaultProjectionWorkers is unset,
	// until/unless SetDefaultProjectionWorkers overrides it.
	initialProjectionWorkers = 8

	// initialProjectionBufferSize is the value used while defaultProjectionBufferSize is unset,
	// until/unless SetDefaultProjectionBufferSize overrides it.
	initialProjectionBufferSize = 1000

	// minProjectionWorkerBuffer is the floor applied to each worker's channel
	// buffer, regardless of how the total buffer divides across workers.
	minProjectionWorkerBuffer = 128
)

// defaultProjectionWorkers is the number of parallel projection goroutines used by
// NewProjectionManager (and, by extension, NewEngine/NewPlugin when no explicit
// worker count is given). Events are routed by hash(AggregateID) % workers, so
// per-aggregate ordering is preserved while independent aggregates project
// concurrently. Stored as an atomic so it can be reconfigured at runtime via
// SetDefaultProjectionWorkers without a lock.
var defaultProjectionWorkers atomic.Int32

// defaultProjectionBufferSize is the total job-channel buffer distributed across
// a ProjectionManager's workers (each worker's channel gets at least
// minProjectionWorkerBuffer slots). Stored as an atomic so it can be
// reconfigured at runtime via SetDefaultProjectionBufferSize.
var defaultProjectionBufferSize atomic.Int32

// SetDefaultProjectionWorkers overrides the default worker count used by future
// NewProjectionManager (and NewEngine/NewPlugin) calls that don't specify one
// explicitly. n < 1 is treated as 1.
func SetDefaultProjectionWorkers(n int) {
	if n < 1 {
		n = 1
	}
	defaultProjectionWorkers.Store(int32(n))
}

// DefaultProjectionWorkers returns the current default worker count.
func DefaultProjectionWorkers() int {
	if n := defaultProjectionWorkers.Load(); n > 0 {
		return int(n)
	}
	return initialProjectionWorkers
}

// SetDefaultProjectionBufferSize overrides the default total buffer used by
// future NewProjectionManager (and NewEngine/NewPlugin) calls that don't
// specify one explicitly. n < 1 is treated as 1.
func SetDefaultProjectionBufferSize(n int) {
	if n < 1 {
		n = 1
	}
	defaultProjectionBufferSize.Store(int32(n))
}

// DefaultProjectionBufferSize returns the current default total buffer size.
func DefaultProjectionBufferSize() int {
	if n := defaultProjectionBufferSize.Load(); n > 0 {
		return int(n)
	}
	return initialProjectionBufferSize
}

type IDdProjection interface {
	ID() string
}

type TopicsProjection interface {
	Topics() []string
}

type AggregateProjection interface {
	AggregateTypes() []any
}

type EventProjection interface {
	EventTypes() []any
}

type Projection interface {
	HandleEvent(context.Context, Event) error

	// Position returns the last known position in the global event stream.
	Position(context.Context) int64
	SetPosition(context.Context, int64) error

	// Reset to clear state for rebuild
	Reset(context.Context) error
}

type ProjectionHandler func(context.Context, Event) error

// ProjectionBase is an embeddable helper for common Projection logic.
type ProjectionBase struct {
	position int64 // concurrency-safe via atomic
}

// Position/SetPosition with atomic
func (p *ProjectionBase) Position(context.Context) int64 {
	return atomic.LoadInt64(&p.position)
}

func (p *ProjectionBase) SetPosition(ctx context.Context, pos int64) error {
	atomic.StoreInt64(&p.position, pos)
	return nil
}

// Reset sets position to -1
func (p *ProjectionBase) Reset(ctx context.Context) error {
	atomic.StoreInt64(&p.position, -1)
	return nil
}

// ProjectionManager manages multiple projections, each identified by a key.
//
// Events are dispatched to N hash-partitioned worker goroutines. Each worker
// owns a dedicated channel and processes events sequentially — so per-aggregate
// ordering is always guaranteed. Different aggregates fan out across workers and
// project concurrently, eliminating the head-of-line blocking that the original
// single-goroutine design caused under write bursts (e.g. graph nodes emitting
// 17 corpus texts + 11 entity creates in rapid succession).
type ProjectionManager struct {
	mu          sync.RWMutex
	projections map[string]Projection // id -> projection

	// index is an immutable snapshot swapped by Register; handleEvent reads it lock-free.
	index atomic.Pointer[handlerIndex]

	// Hash-partitioned workers.
	workers    []chan Job
	numWorkers int

	stop    chan struct{}
	wg      sync.WaitGroup
	running atomic.Bool
	stopped atomic.Bool

	// gate orders enqueues against Stop: enqueuers hold the read lock from
	// the running check through the send, so no event lands in a queue after
	// its worker has drained it and exited.
	gate sync.RWMutex
}

// handlerIndex maps event types and topics to handlers. Never mutated after publish.
type handlerIndex struct {
	events map[string][]ProjectionHandler // eventType -> handlers
	topics map[string][]ProjectionHandler // topic -> handlers
}

func (hi *handlerIndex) clone() *handlerIndex {
	next := &handlerIndex{
		events: make(map[string][]ProjectionHandler, len(hi.events)+1),
		topics: make(map[string][]ProjectionHandler, len(hi.topics)+1),
	}
	for k, v := range hi.events {
		next.events[k] = v
	}
	for k, v := range hi.topics {
		next.topics[k] = v
	}
	return next
}

// appendHandler replaces m[key] with a fresh slice so published slices stay immutable.
func appendHandler(m map[string][]ProjectionHandler, key string, fn ProjectionHandler) {
	old := m[key]
	grown := make([]ProjectionHandler, len(old)+1)
	copy(grown, old)
	grown[len(old)] = fn
	m[key] = grown
}

// NewProjectionManager creates a ProjectionManager using the current
// DefaultProjectionWorkers/DefaultProjectionBufferSize values.
func NewProjectionManager() *ProjectionManager {
	return NewProjectionManagerWithConfig(DefaultProjectionWorkers(), DefaultProjectionBufferSize())
}

// NewProjectionManagerWithWorkers creates a ProjectionManager with n workers,
// using the current DefaultProjectionBufferSize for the total job buffer.
func NewProjectionManagerWithWorkers(n int) *ProjectionManager {
	return NewProjectionManagerWithConfig(n, DefaultProjectionBufferSize())
}

// NewProjectionManagerWithConfig creates a ProjectionManager with n workers,
// distributing totalBuffer job-channel slots across them (each worker gets at
// least minProjectionWorkerBuffer slots).
func NewProjectionManagerWithConfig(n, totalBuffer int) *ProjectionManager {
	if n < 1 {
		n = 1
	}
	if totalBuffer < 1 {
		totalBuffer = 1
	}
	// Distribute the total buffer across workers; each gets at least minProjectionWorkerBuffer slots.
	perWorker := totalBuffer / n
	if perWorker < minProjectionWorkerBuffer {
		perWorker = minProjectionWorkerBuffer
	}
	workers := make([]chan Job, n)
	for i := range workers {
		workers[i] = make(chan Job, perWorker)
	}
	pm := &ProjectionManager{
		projections: make(map[string]Projection),
		workers:     workers,
		numWorkers:  n,
		stop:        make(chan struct{}),
	}
	pm.index.Store(&handlerIndex{
		events: make(map[string][]ProjectionHandler),
		topics: make(map[string][]ProjectionHandler),
	})
	return pm
}

// List returns an iterator over all registered projections with their IDs.
// Snapshot is taken when List() is called. Iteration order is deterministic
// (sorted by ID). Compatible with Go 1.23+ range-over-func using iter.Seq2.
//
//	for id, proj := range manager.List() {
//	    fmt.Printf("Projection %s: %v\n", id, proj)
//	}
func (pm *ProjectionManager) List() iter.Seq2[string, Projection] {
	pm.mu.RLock()
	snap := make(map[string]Projection, len(pm.projections))
	for id, proj := range pm.projections {
		snap[id] = proj
	}
	pm.mu.RUnlock()

	return func(yield func(string, Projection) bool) {
		for id, proj := range snap {
			if !yield(id, proj) {
				return
			}
		}
	}
}

// Register adds one or more projections to the manager and indexes them by their filters.
func (pm *ProjectionManager) Register(projs ...Projection) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	next := pm.index.Load().clone()
	defer pm.index.Store(next)

	for _, proj := range projs {
		hasFilters := false

		key := projectionKey(proj)
		pm.projections[key] = proj

		fnc := func(ctx context.Context, event Event) error {
			defer func() {
				if r := recover(); r != nil {
					golly.DefaultLogger().Errorf("panic in projection %s: %v", resolveInterfaceName(proj), r)
				}
			}()
			return projectEvent(ctx, proj, event, true)
		}

		if ep, ok := proj.(EventProjection); ok {
			events := ep.EventTypes()
			for _, event := range events {
				appendHandler(next.events, ObjectName(event), fnc)
			}
			hasFilters = true
		}

		topics := projectionTopics(proj)
		if len(topics) > 0 {
			for pos := range topics {
				appendHandler(next.topics, topics[pos], fnc)
			}
			hasFilters = true
		}

		if !hasFilters {
			appendHandler(next.events, AllEvents, fnc)
		}
	}
}

// Start begins async processing of projection events.
// One goroutine is launched per worker slot.
func (pm *ProjectionManager) Start() {
	if pm.running.Swap(true) {
		return // Already running
	}

	for i := range pm.workers {
		pm.wg.Add(1)
		go pm.runWorker(i)
	}
}

// Stop gracefully shuts down all workers, draining in-flight events before returning.
func (pm *ProjectionManager) Stop() {
	trace("stopped called in projection manager")

	if !pm.running.Swap(false) {
		return // Already stopped
	}

	trace("stopping projection manager, draining events")

	pm.gate.Lock()
	pm.stopped.Store(true)
	close(pm.stop)
	pm.gate.Unlock()

	pm.wg.Wait()

	trace("projection manager stopped")
}

// runWorker processes events for one hash partition.
// Events are routed here by aggregateWorkerIndex so same-aggregate ordering
// is preserved within this goroutine while other workers run concurrently.
func (pm *ProjectionManager) runWorker(idx int) {
	defer func() {
		// Drain remaining events from this worker's channel before exiting.
		pm.drainWorker(pm.workers[idx])
		pm.wg.Done()
	}()

	trace("starting projection worker %d", idx)

	ch := pm.workers[idx]
	for {
		select {
		case job := <-ch:
			if job.wait != nil {
				close(job.wait)
				continue
			}
			pm.handleEvent(job.Ctx, job.Event)
		case <-pm.stop:
			return
		}
	}
}

// Wait blocks until all workers have processed every event that was enqueued
// before this call. A sentinel Job is sent to every worker; when all sentinels
// are acknowledged we know the queues are fully drained.
func (pm *ProjectionManager) Wait() {
	pm.gate.RLock()
	if !pm.running.Load() {
		pm.gate.RUnlock()
		return
	}

	var wg sync.WaitGroup
	for _, ch := range pm.workers {
		wg.Add(1)
		wait := make(chan struct{})
		ch <- Job{wait: wait}
		go func(w chan struct{}) {
			<-w
			wg.Done()
		}(wait)
	}
	pm.gate.RUnlock()
	wg.Wait()
}

func (pm *ProjectionManager) drainWorker(ch chan Job) {
	for {
		select {
		case job := <-ch:
			if job.wait != nil {
				close(job.wait)
				continue
			}
			pm.handleEvent(job.Ctx, job.Event)
		default:
			return
		}
	}
}

// dispatch routes an event to the worker responsible for the event's aggregate.
// Routing is deterministic: same AggregateID always maps to the same worker,
// preserving per-aggregate event ordering.
func (pm *ProjectionManager) dispatch(ctx context.Context, evt Event) {
	if !pm.running.Load() {
		pm.dropNotRunning(&evt)
		return
	}

	pm.dispatchDetached(detachForProjections(ctx), fromProjectionHandler(ctx), &evt)
}

// projectionCtxKey marks contexts handed to projection handlers.
type projectionCtxKey struct{}

// detachForProjections detaches ctx for async projection handlers and marks
// it, so an event dispatched from inside a handler is recognised as such.
func detachForProjections(ctx context.Context) context.Context {
	return golly.WithValue(golly.ToGollyContext(ctx).Detach(), projectionCtxKey{}, true)
}

func fromProjectionHandler(ctx context.Context) bool {
	marked, _ := ctx.Value(projectionCtxKey{}).(bool)
	return marked
}

// dispatchDetached is dispatch with an already-detached ctx, letting Send share one
// context across a batch. A nil ctx means the caller saw the manager not running.
// nested reports whether the caller's own ctx came from a projection handler.
//
// When the worker's queue is full the caller blocks until there is room, so
// write bursts apply backpressure instead of losing events. A dispatch from a
// projection handler never blocks (it may be waiting on its own queue) and
// drops the event when the queue is full or Stop is under way.
func (pm *ProjectionManager) dispatchDetached(detached context.Context, nested bool, evt *Event) {
	if detached == nil {
		pm.dropNotRunning(evt)
		return
	}

	if nested {
		if !pm.gate.TryRLock() {
			pm.dropNotRunning(evt)
			return
		}
	} else {
		pm.gate.RLock()
	}
	defer pm.gate.RUnlock()

	if !pm.running.Load() {
		pm.dropNotRunning(evt)
		return
	}

	idx := aggregateWorkerIndex(evt.AggregateID, pm.numWorkers)
	job := Job{Ctx: detached, Event: *evt}

	select {
	case pm.workers[idx] <- job:
		return
	default:
	}

	if nested {
		golly.DefaultLogger().Errorf("projection queue full (worker %d), dropping event %s (aggregate %s) dispatched from a projection handler",
			idx, evt.Type, evt.AggregateID)
		return
	}

	pm.workers[idx] <- job
}

// dropNotRunning logs an event the manager cannot accept. After Stop it is a
// lost event, so it is logged as an error.
func (pm *ProjectionManager) dropNotRunning(evt *Event) {
	if pm.stopped.Load() {
		golly.DefaultLogger().Errorf("projection manager stopped, dropping event %s (aggregate %s)", evt.Type, evt.AggregateID)
		return
	}
	golly.DefaultLogger().Warnf("projection manager not running, dropping event")
}

// aggregateWorkerIndex returns a stable worker slot for the given aggregate ID.
// Inline FNV-32a over the string: same hash as hash/fnv, no allocation.
func aggregateWorkerIndex(aggregateID string, n int) int {
	if n <= 1 {
		return 0
	}

	const (
		offset32 = 2166136261
		prime32  = 16777619
	)

	h := uint32(offset32)
	for i := 0; i < len(aggregateID); i++ {
		h ^= uint32(aggregateID[i])
		h *= prime32
	}
	return int(h) % n
}

// handleEvent routes event to relevant projections using dual indexes
func (pm *ProjectionManager) handleEvent(ctx context.Context, evt Event) {
	idx := pm.index.Load()

	runHandlers(ctx, evt, idx.events[evt.Type])
	runHandlers(ctx, evt, idx.topics[evt.Topic])
	runHandlers(ctx, evt, idx.events[AllEvents])
}

func runHandlers(ctx context.Context, evt Event, handlers []ProjectionHandler) {
	for pos := range handlers {
		if err := handlers[pos](ctx, evt); err != nil {
			golly.DefaultLogger().WithError(err).Errorf("error in projection handler %v: %#v", handlers[pos], evt)
		}
	}
}

// Get returns a projection by ID.
// Returns an error if the projection is not found.
// Returns nil if the projection is found.
// Returns nil if the projection is found.
func (pm *ProjectionManager) Get(projID string) (Projection, error) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	proj, ok := pm.projections[projID]
	if !ok {
		return nil, fmt.Errorf("projection %s not found", projID)
	}

	return proj, nil
}

// Rebuild resets a single projection, then processes all events from version 0 upward.
func (pm *ProjectionManager) Rebuild(ctx context.Context, eng *Engine, projID string) error {
	pm.mu.Lock()
	proj, ok := pm.projections[projID]
	pm.mu.Unlock()

	if !ok {
		return fmt.Errorf("projection %s not found", projID)
	}

	if err := proj.Reset(ctx); err != nil {
		return err
	}

	// -1 means no events processed
	if err := proj.SetPosition(ctx, -1); err != nil {
		return err
	}

	return pm.processProjection(ctx, eng, proj, 0, projectionBatchSize)
}

// RunToEnd catches up a single projection from its current position to the end of the stream.
func (pm *ProjectionManager) RunToEnd(ctx context.Context, eng *Engine, projID string) error {
	pm.mu.Lock()
	proj, ok := pm.projections[projID]
	pm.mu.Unlock()

	if !ok {
		return fmt.Errorf("projection not found: %s", projID)
	}

	// Start from the projection's current position + 1
	currentPos := proj.Position(ctx)
	startPos := int(currentPos + 1)

	// Use processProjection which handles filtering and position updates correctly
	return pm.processProjection(ctx, eng, proj, startPos, projectionBatchSize)
}

// processProjection loads events from 'fromGlobalVersion' in batches, calling p.HandleEvent,
// then does ONE p.SetPosition() at the very end (avoiding N+1 position updates).
func (pm *ProjectionManager) processProjection(
	ctx context.Context,
	eng *Engine,
	p Projection,
	fromGlobalVersion int,
	batchSize int,
) error {
	trace("Processing projection %s from version %d", resolveInterfaceName(p), fromGlobalVersion)
	filter := projectionFilters(p, fromGlobalVersion)

	var lastGlobalVersion int64 = -1

	err := eng.LoadEvents(ctx, batchSize, func(events []Event) error {
		if len(events) == 0 {
			return nil
		}

		// Process all events in batch (no position updates per event)
		for i := range events {
			if err := projectEvent(ctx, p, events[i], false); err != nil {
				return err
			}
		}

		// Check for cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Track last processed version
		lastGlobalVersion = events[len(events)-1].GlobalVersion
		return nil
	}, filter)

	// Set position once at the end (only if we processed events)
	if lastGlobalVersion > -1 {
		if e := p.SetPosition(ctx, lastGlobalVersion); e != nil {
			err = errors.Join(err, e)
		}
	}

	return err
}

func projectionKey(p Projection) string {
	if pi, ok := p.(IDdProjection); ok {
		return pi.ID()
	}
	return ObjectPath(p)
}

func projectionFilters(p Projection, fromGlobalVersion int) EventFilter {
	filter := EventFilter{
		FromGlobalVersion: fromGlobalVersion,
	}

	if tp, ok := p.(TopicsProjection); ok {
		filter.Topics = tp.Topics()
	}

	if ap, ok := p.(AggregateProjection); ok {
		filter.AggregateTypes = golly.Map(ap.AggregateTypes(), ObjectName)
	}
	return filter
}

func projectionTopics(p Projection) []string {
	var topics []string
	if tp, ok := p.(TopicsProjection); ok {
		topics = append(topics, tp.Topics()...)
	}

	if ap, ok := p.(AggregateProjection); ok {
		topics = append(topics, golly.Map(ap.AggregateTypes(), NameToTopicUnicode)...)
	}

	return topics
}

// eventTopics determines what topics an event should be published to
func eventTopic(evt *Event) string {

	// If the event has a Topic field, use it
	if evt.Topic != "" {
		return evt.Topic
	}

	// Generate topic from AggregateType
	if evt.AggregateType != "" {
		return NameToTopicUnicode(evt.AggregateType)
	}

	return ""
}

func projectEvent(ctx context.Context, proj Projection, evt Event, setPosition bool) error {
	if err := proj.HandleEvent(ctx, evt); err != nil {
		return err
	}
	if setPosition {
		return proj.SetPosition(ctx, evt.GlobalVersion)
	}
	return nil
}
