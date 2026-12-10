package kafka

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/golly-go/golly"
)

// Service implements golly.Service for Kafka consumers
type Service struct {
	consumers *ConsumerManager
	app       *golly.Application
	ctx       context.Context
	cancel    context.CancelFunc
	running   atomic.Bool
}

// NewService creates a new Kafka service
func NewService(plugin *Plugin) *Service {
	return &Service{}
}

// Name returns the service name
func (s *Service) Name() string {
	return "kafka-consumers"
}

// Description returns the service description
func (s *Service) Description() string {
	return "Kafka consumer service for processing messages"
}

// Initialize prepares the service
func (s *Service) Initialize(app *golly.Application) error {
	plugin := GetPlugin()

	if plugin == nil {
		return fmt.Errorf("kafka plugin not found")
	}

	s.consumers = plugin.consumerManager

	s.app = app
	return nil
}

// Start begins the Kafka consumer service and blocks until Stop is called.
// The framework runs this in its own goroutine.
func (s *Service) Start() error {
	s.ctx, s.cancel = context.WithCancel(context.Background())

	if err := s.consumers.Start(); err != nil {
		return err
	}

	s.running.Store(true)
	// Block until Stop is called
	<-s.ctx.Done()
	s.running.Store(false)

	return nil
}

// Stop gracefully stops the Kafka consumer service, waiting for in-flight
// handlers however long they take.
func (s *Service) Stop() error {
	return s.StopContext(context.Background())
}

// StopContext drains the consumers until ctx is done (see
// ConsumerManager.StopContext), then unblocks Start. golly calls it on
// application shutdown with the shutdown deadline.
func (s *Service) StopContext(ctx context.Context) error {
	var err error
	if s.consumers != nil {
		err = s.consumers.StopContext(ctx)
	}

	// Signal Start() to unblock
	if s.cancel != nil {
		s.cancel()
	}

	return err
}

// IsRunning indicates if the service is active
func (s *Service) IsRunning() bool {
	if s.ctx == nil {
		return false
	}

	return s.running.Load()
}
