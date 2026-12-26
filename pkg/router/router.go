package router

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/message/router/middleware"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

// RouterSubscription represents a single handler subscription registered on a [RouterManager].
type RouterSubscription struct {
	handler *message.Handler
	topic   string
	closed  atomic.Bool
}

// Topic implements [messaging.Subscription].
func (s *RouterSubscription) Topic() string { return s.topic }

// Close stops this handler on the Watermill router without closing the router itself.
func (s *RouterSubscription) Close() Error {
	if s.closed.Swap(true) {
		return nil
	}
	s.handler.Stop()
	<-s.handler.Stopped()
	return nil
}

// RouterManager owns a Watermill [*message.Router], its middlewares, dynamic handler
// subscriptions, and lifecycle coordination.
type RouterManager struct {
	router     *message.Router
	logger     watermill.LoggerAdapter
	runErr     error
	done       chan struct{}
	cancel     context.CancelFunc
	handlerSeq atomic.Uint64
	mu         sync.Mutex
	started    bool
	closed     bool
}

var (
	createRouter      = message.NewRouter
	createPoisonQueue = middleware.PoisonQueue
)

// NewRouterManager constructs a [RouterManager] configured with cfg, logger, optional
// poisonQueuePub (required when cfg.Middlewares.PoisonQueueTopic is non-empty), and
// custom [WatermillMiddleware] Beams.
func NewRouterManager(
	cfg RouterConfig,
	logger watermill.LoggerAdapter,
	poisonQueuePub message.Publisher,
	customMiddlewares []WatermillMiddleware,
) (*RouterManager, Error) {
	if logger == nil {
		logger = watermill.NopLogger{}
	}
	r, err := createRouter(message.RouterConfig{
		CloseTimeout: cfg.CloseTimeout,
	}, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillRouterErrorName, err)
	}

	if cfg.Middlewares.CorrelationID {
		r.AddMiddleware(middleware.CorrelationID)
	}
	if cfg.Middlewares.Recoverer {
		r.AddMiddleware(middleware.Recoverer)
	}
	if cfg.Middlewares.Timeout > 0 {
		r.AddMiddleware(middleware.Timeout(cfg.Middlewares.Timeout))
	}
	if cfg.Middlewares.Retry.MaxRetries > 0 {
		retryMw := middleware.Retry{
			MaxRetries:      cfg.Middlewares.Retry.MaxRetries,
			InitialInterval: cfg.Middlewares.Retry.InitialInterval,
			MaxInterval:     cfg.Middlewares.Retry.MaxInterval,
			Multiplier:      cfg.Middlewares.Retry.Multiplier,
			Logger:          logger,
		}
		r.AddMiddleware(retryMw.Middleware)
	}
	if cfg.Middlewares.PoisonQueueTopic != "" {
		if poisonQueuePub == nil {
			return nil, NewWatermillError(
				WatermillConfigErrorName,
				"poisonQueue.topic is configured but no publisher is available",
				"topic", cfg.Middlewares.PoisonQueueTopic,
			)
		}
		pq, pqErr := createPoisonQueue(poisonQueuePub, cfg.Middlewares.PoisonQueueTopic)
		if pqErr != nil {
			return nil, NewWatermillWrappedError(WatermillRouterErrorName, pqErr)
		}
		r.AddMiddleware(pq)
	}
	for _, cm := range customMiddlewares {
		if cm == nil {
			continue
		}
		if mw := cm.Middleware(); mw != nil {
			r.AddMiddleware(mw)
		}
	}

	return &RouterManager{
		router: r,
		logger: logger,
		done:   make(chan struct{}),
	}, nil
}

// Router returns the underlying Watermill [*message.Router].
func (m *RouterManager) Router() *message.Router {
	return m.router
}

// AddSubscription registers a consumer handler for topic on sub and ensures the handler
// is running immediately when the router is started (or lazy-starts the router).
//
//nolint:contextcheck // Fallback to background context when caller passes nil
func (m *RouterManager) AddSubscription(
	ctx context.Context,
	topic string,
	sub message.Subscriber,
	handler messaging.HandlerFunc,
) (*RouterSubscription, Error) {
	if topic == "" {
		return nil, NewWatermillError(WatermillConfigErrorName, "topic cannot be empty")
	}
	if sub == nil {
		return nil, NewWatermillError(WatermillConfigErrorName, "subscriber cannot be nil", "topic", topic)
	}
	if handler == nil {
		return nil, NewWatermillError(WatermillConfigErrorName, "handler cannot be nil", "topic", topic)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, NewWatermillError(WatermillRouterErrorName, "watermill router is closed")
	}

	seq := m.handlerSeq.Add(1)
	handlerName := fmt.Sprintf("rays.sub.%s.%d", topic, seq)

	wmHandler := m.router.AddConsumerHandler(
		handlerName,
		topic,
		sub,
		func(wm *message.Message) error {
			rm := FromWatermillMessage(wm)
			return handler(rm.Context(), rm)
		},
	)

	alreadyStarted := m.started
	m.mu.Unlock()

	if !alreadyStarted {
		if err := m.Start(ctx); err != nil {
			return nil, err
		}
	} else {
		runCtx := ctx
		if runCtx == nil {
			runCtx = context.Background()
		}
		if err := m.router.RunHandlers(runCtx); err != nil {
			return nil, NewWatermillWrappedError(WatermillRouterErrorName, err, "topic", topic)
		}
	}

	<-wmHandler.Started()
	return &RouterSubscription{
		handler: wmHandler,
		topic:   topic,
	}, nil
}

// Start launches the underlying Watermill router in a background goroutine and waits
// until it signals readiness. Subsequent calls after Start are idempotent no-ops.
//
//nolint:contextcheck // Fallback to background context when caller passes nil
func (m *RouterManager) Start(ctx context.Context) Error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return NewWatermillError(WatermillRouterErrorName, "watermill router is closed")
	}
	if m.started {
		m.mu.Unlock()
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.started = true
	m.mu.Unlock()

	go func() {
		err := m.router.Run(runCtx)
		m.mu.Lock()
		m.runErr = err
		m.mu.Unlock()
		close(m.done)
	}()

	select {
	case <-m.router.Running():
		return nil
	case <-m.done:
		m.mu.Lock()
		err := m.runErr
		m.mu.Unlock()
		return NewWatermillWrappedError(WatermillRouterErrorName, err)
	}
}

// Wait blocks until the router shuts down (if started).
func (m *RouterManager) Wait() {
	m.mu.Lock()
	started := m.started
	done := m.done
	m.mu.Unlock()
	if !started {
		return
	}
	<-done
}

// Close gracefully closes the Watermill router and waits for its run loop to exit.
func (m *RouterManager) Close() Error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	started := m.started
	cancel := m.cancel
	done := m.done
	alreadyExited := false
	if started {
		select {
		case <-done:
			alreadyExited = true
		default:
		}
	}
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if alreadyExited {
		return nil
	}
	err := m.router.Close()
	if started {
		<-done
	}
	if err != nil {
		return NewWatermillWrappedError(WatermillRouterErrorName, err)
	}
	return nil
}
