package router

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/message/router/middleware"
	"github.com/timandy/routine"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

var activeSubLocal = routine.NewThreadLocal[*RouterSubscription]()

// RouterSubscription represents a single handler subscription registered on a [RouterManager].
type RouterSubscription struct {
	handler     *message.Handler
	cancel      context.CancelFunc
	onClose     func()
	topic       string
	callbacks   sync.WaitGroup
	activeCount int
	stopOnce    sync.Once
	mu          sync.Mutex
	closed      bool
	stopped     bool
}

// Topic implements [messaging.Subscription].
func (s *RouterSubscription) Topic() string { return s.topic }

func (s *RouterSubscription) setOnClose(fn func()) {
	s.mu.Lock()
	s.onClose = fn
	s.mu.Unlock()
}

func (s *RouterSubscription) fireOnCloseIfDrained() {
	s.mu.Lock()
	var onClose func()
	if s.stopped && s.activeCount == 0 && s.onClose != nil {
		onClose = s.onClose
		s.onClose = nil
	}
	s.mu.Unlock()
	if onClose != nil {
		onClose()
	}
}

// Close stops this handler on the Watermill router and waits for in-flight callbacks
// to finish (unless invoked from inside this subscription's own callback). Repeated
// external calls all wait until in-flight callbacks have completed.
func (s *RouterSubscription) Close() Error {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()

		s.handler.Stop()
		if s.cancel != nil {
			s.cancel()
		}
		<-s.handler.Stopped()

		s.mu.Lock()
		s.stopped = true
		s.mu.Unlock()
		s.fireOnCloseIfDrained()
	})
	if activeSubLocal.Get() != s {
		s.callbacks.Wait()
	}
	return nil
}

type keepAliveSubscriber struct {
	ch   chan *message.Message
	once sync.Once
}

func (k *keepAliveSubscriber) closeCh() {
	k.once.Do(func() { close(k.ch) })
}

func (k *keepAliveSubscriber) Subscribe(ctx context.Context, _ string) (<-chan *message.Message, error) {
	go func() {
		<-ctx.Done()
		k.closeCh()
	}()
	return k.ch, nil
}

func (k *keepAliveSubscriber) Close() error {
	k.closeCh()
	return nil
}

func keepAliveHandler(*message.Message) error { return nil }

type preOpenedSubscriber struct {
	ch     <-chan *message.Message
	cancel context.CancelFunc
	once   sync.Once
}

func (s *preOpenedSubscriber) Subscribe(ctx context.Context, _ string) (<-chan *message.Message, error) {
	go func() {
		<-ctx.Done()
		s.once.Do(s.cancel)
	}()
	return s.ch, nil
}

func (s *preOpenedSubscriber) Close() error {
	s.once.Do(s.cancel)
	return nil
}

// RouterManager owns a Watermill [*message.Router], its middlewares, dynamic handler
// subscriptions, and lifecycle coordination.
type RouterManager struct {
	logger            watermill.LoggerAdapter
	poisonQueuePub    message.Publisher
	router            *message.Router
	runErr            error
	startErr          Error
	done              chan struct{}
	readyCh           chan struct{}
	closedCh          chan struct{}
	cancel            context.CancelFunc
	customMiddlewares []WatermillMiddleware
	cfg               RouterConfig
	handlerSeq        atomic.Uint64
	closeOnce         sync.Once
	mu                sync.Mutex
	starting          bool
	ready             bool
	startedOnce       bool
	closed            bool
}

var (
	createRouter      = message.NewRouter
	createPoisonQueue = func(pub message.Publisher, topic string) (message.HandlerMiddleware, error) {
		return middleware.PoisonQueueWithFilter(pub, topic, func(err error) bool {
			return !errors.Is(err, context.Canceled)
		})
	}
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
	mgr := &RouterManager{
		cfg:               cfg,
		logger:            logger,
		poisonQueuePub:    poisonQueuePub,
		customMiddlewares: append([]WatermillMiddleware(nil), customMiddlewares...),
		done:              make(chan struct{}),
		closedCh:          make(chan struct{}),
	}
	r, err := mgr.buildRouter()
	if err != nil {
		return nil, err
	}
	mgr.router = r
	return mgr, nil
}

func (m *RouterManager) buildRouter() (*message.Router, Error) {
	r, err := createRouter(message.RouterConfig{
		CloseTimeout: m.cfg.CloseTimeout,
	}, m.logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillRouterErrorName, err)
	}

	// Watermill executes middlewares in registration order (first added is outermost):
	// CorrelationID -> PoisonQueue -> Retry -> Timeout -> Recoverer -> custom middlewares.
	// This ensures panics become errors before Retry/PoisonQueue, and retries complete
	// before PoisonQueue dead-letters a terminal failure.
	if m.cfg.Middlewares.CorrelationID {
		r.AddMiddleware(middleware.CorrelationID)
	}
	if m.cfg.Middlewares.PoisonQueueTopic != "" {
		if m.poisonQueuePub == nil {
			return nil, NewWatermillError(
				WatermillConfigErrorName,
				"poisonQueue.topic is configured but no publisher is available",
				"topic", m.cfg.Middlewares.PoisonQueueTopic,
			)
		}
		pq, pqErr := createPoisonQueue(m.poisonQueuePub, m.cfg.Middlewares.PoisonQueueTopic)
		if pqErr != nil {
			return nil, NewWatermillWrappedError(WatermillRouterErrorName, pqErr)
		}
		r.AddMiddleware(pq)
	}
	if m.cfg.Middlewares.Retry.MaxRetries > 0 {
		retryMw := middleware.Retry{
			MaxRetries:      m.cfg.Middlewares.Retry.MaxRetries,
			InitialInterval: m.cfg.Middlewares.Retry.InitialInterval,
			MaxInterval:     m.cfg.Middlewares.Retry.MaxInterval,
			Multiplier:      m.cfg.Middlewares.Retry.Multiplier,
			Logger:          m.logger,
		}
		r.AddMiddleware(retryMw.Middleware)
	}
	if m.cfg.Middlewares.Timeout > 0 {
		r.AddMiddleware(middleware.Timeout(m.cfg.Middlewares.Timeout))
	}
	if m.cfg.Middlewares.Recoverer {
		r.AddMiddleware(middleware.Recoverer)
	}
	for _, cm := range m.customMiddlewares {
		if cm == nil {
			continue
		}
		if mw := cm.Middleware(); mw != nil {
			r.AddMiddleware(mw)
		}
	}
	return r, nil
}

// Router returns the currently active underlying Watermill [*message.Router].
func (m *RouterManager) Router() *message.Router {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.router
}

// AddSubscription registers a consumer handler for topic on sub and ensures the handler
// is running immediately when the router is started (or lazy-starts/recreates the router).
func (m *RouterManager) AddSubscription(
	ctx context.Context,
	topic string,
	sub message.Subscriber,
	handler messaging.HandlerFunc,
) (*RouterSubscription, Error) {
	return m.addSubscription(ctx, topic, sub, handler, nil)
}

//nolint:contextcheck // Fallback to background context when caller passes nil
func (m *RouterManager) addSubscription(
	ctx context.Context,
	topic string,
	sub message.Subscriber,
	handler messaging.HandlerFunc,
	isClosed func() bool,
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

	runCtx := ctx
	if runCtx == nil {
		runCtx = context.Background()
	}

	// Start the managed router with an independent lifecycle context so canceling one
	// subscription's context cannot terminate the router for other subscriptions.
	if err := m.Start(context.Background()); err != nil {
		return nil, err
	}

	// Pre-subscribe before registering on the Watermill router so a Subscribe failure
	// never leaves an unstarted handler trapped inside the router.
	subCtx, subCancel := context.WithCancel(runCtx)
	msgsCh, subErr := sub.Subscribe(subCtx, topic)
	if subErr != nil {
		subCancel()
		return nil, NewWatermillWrappedError(WatermillRouterErrorName, subErr, "topic", topic)
	}

	preOpened := &preOpenedSubscriber{
		ch:     msgsCh,
		cancel: subCancel,
	}

	routerSub := &RouterSubscription{
		cancel: subCancel,
		topic:  topic,
	}

	m.mu.Lock()
	if m.closed || m.router.IsClosed() {
		m.mu.Unlock()
		subCancel()
		return nil, NewWatermillError(WatermillRouterErrorName, "watermill router is closed")
	}
	r := m.router
	seq := m.handlerSeq.Add(1)
	handlerName := fmt.Sprintf("rays.sub.%s.%d", topic, seq)

	wmHandler := r.AddConsumerHandler(
		handlerName,
		topic,
		preOpened,
		func(wm *message.Message) error {
			routerSub.mu.Lock()
			if routerSub.closed || (isClosed != nil && isClosed()) {
				routerSub.mu.Unlock()
				// Nack directly and return nil so closed-handle deliveries are requeued
				// rather than retried or diverted into PoisonQueue.
				wm.Nack()
				return nil
			}
			routerSub.activeCount++
			routerSub.callbacks.Add(1)
			routerSub.mu.Unlock()
			defer func() {
				routerSub.mu.Lock()
				routerSub.activeCount--
				routerSub.mu.Unlock()
				routerSub.fireOnCloseIfDrained()
				routerSub.callbacks.Done()
			}()

			activeSubLocal.Set(routerSub)
			defer activeSubLocal.Remove()

			rm := FromWatermillMessage(wm)
			return handler(rm.Context(), rm)
		},
	)
	routerSub.handler = wmHandler
	m.mu.Unlock()

	// Start pending handlers with an independent manager context so concurrent
	// subscriptions never inherit another caller's cancellation context.
	if err := r.RunHandlers(context.Background()); err != nil {
		subCancel()
		return nil, NewWatermillWrappedError(WatermillRouterErrorName, err, "topic", topic)
	}

	<-wmHandler.Started()
	return routerSub, nil
}

// Start launches the underlying Watermill router in a background goroutine and waits
// until it signals readiness. Concurrent callers wait on the same startup attempt;
// if a previous router terminated after its last handler stopped, Start replaces it
// with a fresh router instance.
//
//nolint:contextcheck // Fallback to background context when caller passes nil
func (m *RouterManager) Start(ctx context.Context) Error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return NewWatermillError(WatermillRouterErrorName, "watermill router is closed")
	}
	if m.ready && !m.router.IsClosed() {
		m.mu.Unlock()
		return nil
	}
	if m.starting {
		readyCh := m.readyCh
		m.mu.Unlock()
		<-readyCh
		m.mu.Lock()
		err := m.startErr
		m.mu.Unlock()
		return err
	}
	if m.router.IsClosed() {
		newR, err := m.buildRouter()
		if err != nil {
			m.mu.Unlock()
			return err
		}
		m.router = newR
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithCancel(ctx)
	r := m.router
	// Register an internal sentinel handler right before Run so stopping the last user
	// subscription never triggers Watermill's watchAllHandlersStopped to close the router.
	keepAlive := &keepAliveSubscriber{ch: make(chan *message.Message)}
	r.AddConsumerHandler("rays.router.keepalive", "__rays.keepalive__", keepAlive, keepAliveHandler)
	done := make(chan struct{})
	readyCh := make(chan struct{})
	m.cancel = cancel
	m.done = done
	m.readyCh = readyCh
	m.starting = true
	m.startedOnce = true
	m.ready = false
	m.startErr = nil
	m.runErr = nil
	m.mu.Unlock()

	go func() {
		err := r.Run(runCtx)
		m.mu.Lock()
		m.runErr = err
		m.mu.Unlock()
		close(done)
	}()

	select {
	case <-r.Running():
		m.mu.Lock()
		m.ready = true
		m.starting = false
		m.mu.Unlock()
		close(readyCh)
		return nil
	case <-done:
		m.mu.Lock()
		var startErr Error
		if m.runErr != nil {
			startErr = NewWatermillWrappedError(WatermillRouterErrorName, m.runErr)
		}
		m.startErr = startErr
		m.starting = false
		m.mu.Unlock()
		close(readyCh)
		return startErr
	}
}

// Wait blocks until the [RouterManager] is closed (if it has been started).
func (m *RouterManager) Wait() {
	m.mu.Lock()
	started := m.startedOnce
	closedCh := m.closedCh
	m.mu.Unlock()
	if !started {
		return
	}
	<-closedCh
}

// Close gracefully closes the Watermill router before canceling its parent context
// and waits for the router run loop to exit.
func (m *RouterManager) Close() Error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	r := m.router
	started := m.startedOnce
	cancel := m.cancel
	done := m.done
	alreadyExited := !started
	if started {
		select {
		case <-done:
			alreadyExited = true
		default:
		}
	}
	m.mu.Unlock()

	defer m.closeOnce.Do(func() { close(m.closedCh) })

	if alreadyExited {
		if cancel != nil {
			cancel()
		}
		return nil
	}
	closeErr := r.Close()
	if cancel != nil {
		cancel()
	}
	<-done
	if closeErr != nil {
		return NewWatermillWrappedError(WatermillRouterErrorName, closeErr)
	}
	return nil
}
