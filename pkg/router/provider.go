package router

import (
	"context"
	"maps"
	"strings"
	"sync"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultBrokerAlias  = "default"
	defaultDriverName   = "gochannel"
	defaultInstanceName = "primary"
)

type subscriberCacheKey struct {
	driver       string
	instance     string
	group        string
	subscriberID string
	deliveryMode messaging.DeliveryMode
}

// ProviderConfig holds the configuration for [WatermillMessagingProvider].
type ProviderConfig struct {
	Primary string
	Router  RouterConfig
}

// WatermillMessagingProvider implements [messaging.MessagingProvider] and [WatermillAccess]
// by coordinating registered [WatermillDriverEngine] Beams and a managed [RouterManager].
type WatermillMessagingProvider struct {
	Manager
	logger        watermill.LoggerAdapter
	txManager     TransactionManager
	routerMgr     *RouterManager
	engines       map[string]WatermillDriverEngine
	publishers    map[string]message.Publisher
	subscribers   map[subscriberCacheKey]message.Subscriber
	primary       string
	pubDecorators []WatermillPublisherDecorator
	subDecorators []WatermillSubscriberDecorator
	mu            sync.Mutex
	closed        bool
}

var (
	_ messaging.MessagingProvider = &WatermillMessagingProvider{}
	_ WatermillAccess             = &watermillAccessAdapter{}
)

// NewWatermillMessagingProvider constructs a [WatermillMessagingProvider].
func NewWatermillMessagingProvider(
	cfg *ProviderConfig,
	engines map[string]WatermillDriverEngine,
	middlewares []WatermillMiddleware,
	pubDecorators []WatermillPublisherDecorator,
	subDecorators []WatermillSubscriberDecorator,
	txManager TransactionManager,
	logger watermill.LoggerAdapter,
) (*WatermillMessagingProvider, Error) {
	if cfg == nil {
		def := ProviderConfig{Primary: defaultDriverName, Router: DefaultRouterConfig()}
		cfg = &def
	}
	if logger == nil {
		logger = watermill.NopLogger{}
	}
	primary := strings.TrimSpace(cfg.Primary)
	if primary == "" {
		primary = defaultDriverName
	}

	copiedEngines := make(map[string]WatermillDriverEngine, len(engines))
	maps.Copy(copiedEngines, engines)

	p := &WatermillMessagingProvider{
		primary:       primary,
		engines:       copiedEngines,
		publishers:    make(map[string]message.Publisher),
		subscribers:   make(map[subscriberCacheKey]message.Subscriber),
		pubDecorators: append([]WatermillPublisherDecorator(nil), pubDecorators...),
		subDecorators: append([]WatermillSubscriberDecorator(nil), subDecorators...),
		txManager:     txManager,
		logger:        logger,
	}

	var poisonPub message.Publisher
	if cfg.Router.Middlewares.PoisonQueueTopic != "" {
		pub, err := p.rawPublisher(defaultBrokerAlias)
		if err != nil {
			return nil, err
		}
		poisonPub = pub
	}

	routerMgr, err := NewRouterManager(cfg.Router, logger, poisonPub, middlewares)
	if err != nil {
		return nil, err
	}
	p.routerMgr = routerMgr
	return p, nil
}

// RouterManager returns the underlying [RouterManager].
func (p *WatermillMessagingProvider) RouterManager() *RouterManager {
	return p.routerMgr
}

// Router implements [WatermillAccess].
func (p *WatermillMessagingProvider) Router() *message.Router {
	return p.routerMgr.Router()
}

// Logger implements [WatermillAccess].
func (p *WatermillMessagingProvider) Logger() watermill.LoggerAdapter {
	return p.logger
}

// Publisher implements [WatermillAccess] via [WatermillMessagingProvider.RawPublisher].
// Note: [messaging.MessagingProvider.Publisher] and [WatermillAccess.Publisher] have different
// return types, so [WatermillAccess] is exposed via [WatermillMessagingProvider.Access].
func (p *WatermillMessagingProvider) Access() WatermillAccess {
	return &watermillAccessAdapter{provider: p}
}

type nonClosingPublisher struct {
	next message.Publisher
}

func (p *nonClosingPublisher) Publish(topic string, messages ...*message.Message) error {
	//nolint:wrapcheck // Transparently forwards underlying Watermill publisher error
	return p.next.Publish(topic, messages...)
}

func (p *nonClosingPublisher) Close() error { return nil }

type nonClosingSubscriber struct {
	next    message.Subscriber
	cancels map[uint64]context.CancelFunc
	nextID  uint64
	mu      sync.Mutex
	closed  bool
}

func newNonClosingSubscriber(next message.Subscriber) *nonClosingSubscriber {
	return &nonClosingSubscriber{
		next:    next,
		cancels: make(map[uint64]context.CancelFunc),
	}
}

//nolint:contextcheck // Fallback to background context when caller passes nil
func (s *nonClosingSubscriber) Subscribe(ctx context.Context, topic string) (<-chan *message.Message, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, NewWatermillError(messaging.MessagingClosedErrorName, "watermill subscriber view is closed")
	}
	subCtx, subCancel := context.WithCancel(ctx)
	s.nextID++
	id := s.nextID
	s.cancels[id] = subCancel
	s.mu.Unlock()

	context.AfterFunc(subCtx, func() {
		s.mu.Lock()
		delete(s.cancels, id)
		s.mu.Unlock()
	})

	ch, err := s.next.Subscribe(subCtx, topic)
	if err != nil {
		subCancel()
		//nolint:wrapcheck // Transparently forwards underlying Watermill subscriber error
		return nil, err
	}
	return ch, nil
}

func (s *nonClosingSubscriber) SubscribeInitialize(topic string) error {
	if init, ok := s.next.(message.SubscribeInitializer); ok {
		//nolint:wrapcheck // Transparently forwards underlying Watermill SubscribeInitialize error
		return init.SubscribeInitialize(topic)
	}
	return nil
}

func (s *nonClosingSubscriber) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	cancels := s.cancels
	s.cancels = nil
	s.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	return nil
}

type watermillAccessAdapter struct {
	provider *WatermillMessagingProvider
}

func (a *watermillAccessAdapter) Router() *message.Router {
	return a.provider.routerMgr.Router()
}

func (a *watermillAccessAdapter) Publisher(name string) (message.Publisher, Error) {
	pub, err := a.provider.rawPublisher(name)
	if err != nil {
		return nil, err
	}
	return &nonClosingPublisher{next: pub}, nil
}

func (a *watermillAccessAdapter) Subscriber(name string, opts ...messaging.SubscribeOption) (message.Subscriber, Error) {
	resolved, err := messaging.ApplySubscribeOptions(opts...)
	if err != nil {
		return nil, err
	}
	sub, err := a.provider.rawSubscriber(name, resolved)
	if err != nil {
		return nil, err
	}
	return newNonClosingSubscriber(sub), nil
}

func (a *watermillAccessAdapter) Logger() watermill.LoggerAdapter {
	return a.provider.logger
}

// Provide implements [messaging.MessagingProvider].
func (p *WatermillMessagingProvider) Provide(name string) (messaging.PubSub, Error) {
	driver, instance := p.parseTarget(name)
	key := driver + ":" + instance

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, NewWatermillError(messaging.MessagingClosedErrorName, "watermill messaging provider is closed")
	}
	if _, ok := p.engines[driver]; !ok {
		return nil, NewWatermillError(WatermillConfigErrorName, "unknown watermill driver", "driver", driver)
	}
	return &WatermillBrokerPubSub{
		provider: p,
		target:   key,
		subs:     make(map[*RouterSubscription]struct{}),
		cancels:  make(map[uint64]context.CancelFunc),
	}, nil
}

// Publisher implements [messaging.MessagingProvider].
func (p *WatermillMessagingProvider) Publisher(name string) (messaging.Publisher, Error) {
	return p.Provide(name)
}

// Subscriber implements [messaging.MessagingProvider].
func (p *WatermillMessagingProvider) Subscriber(name string) (messaging.Subscriber, Error) {
	return p.Provide(name)
}

// Close closes the Watermill router and all cached publishers and subscribers.
func (p *WatermillMessagingProvider) Close() Error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	pubs := make([]message.Publisher, 0, len(p.publishers))
	for _, pub := range p.publishers {
		pubs = append(pubs, pub)
	}
	subs := make([]message.Subscriber, 0, len(p.subscribers))
	for _, sub := range p.subscribers {
		subs = append(subs, sub)
	}
	p.mu.Unlock()

	var firstErr Error
	if err := p.routerMgr.Close(); err != nil {
		firstErr = err
	}

	closedSet := make(map[any]struct{}, len(pubs)+len(subs))
	for _, sub := range subs {
		if _, seen := closedSet[sub]; seen {
			continue
		}
		closedSet[sub] = struct{}{}
		if err := sub.Close(); err != nil && firstErr == nil {
			firstErr = NewWatermillWrappedError(WatermillDriverErrorName, err)
		}
	}
	for _, pub := range pubs {
		if _, seen := closedSet[pub]; seen {
			continue
		}
		closedSet[pub] = struct{}{}
		if err := pub.Close(); err != nil && firstErr == nil {
			firstErr = NewWatermillWrappedError(WatermillDriverErrorName, err)
		}
	}
	return firstErr
}

func (p *WatermillMessagingProvider) parseTarget(name string) (driver, instance string) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || trimmed == defaultBrokerAlias {
		trimmed = p.primary
	}
	driver = trimmed
	instance = defaultInstanceName
	if parts := strings.SplitN(trimmed, ":", 2); len(parts) == 2 {
		driver = strings.TrimSpace(parts[0])
		if inst := strings.TrimSpace(parts[1]); inst != "" {
			instance = inst
		}
	}
	return driver, instance
}

func (p *WatermillMessagingProvider) rawPublisher(name string) (message.Publisher, Error) {
	driver, instance := p.parseTarget(name)
	key := driver + ":" + instance

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, NewWatermillError(messaging.MessagingClosedErrorName, "watermill messaging provider is closed")
	}
	if pub, ok := p.publishers[key]; ok {
		return pub, nil
	}
	engine, ok := p.engines[driver]
	if !ok {
		return nil, NewWatermillError(WatermillConfigErrorName, "unknown watermill driver", "driver", driver)
	}
	pub, err := engine.Publisher(instance, p.logger)
	if err != nil {
		return nil, err
	}
	for _, dec := range p.pubDecorators {
		if dec == nil {
			continue
		}
		decorated, decErr := dec.DecoratePublisher(key, pub)
		if decErr != nil {
			//nolint:errcheck // Best-effort cleanup of publisher on decorator failure
			_ = pub.Close()
			return nil, decErr
		}
		if decorated != nil {
			pub = decorated
		}
	}
	p.publishers[key] = pub
	return pub, nil
}

func (p *WatermillMessagingProvider) rawSubscriber(name string, opts messaging.SubscribeOptions) (message.Subscriber, Error) {
	driver, instance := p.parseTarget(name)
	brokerKey := driver + ":" + instance
	if opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST && opts.SubscriberID == "" {
		opts.SubscriberID = watermill.NewUUID()
	}
	cacheKey := subscriberCacheKey{
		driver:       driver,
		instance:     instance,
		deliveryMode: opts.DeliveryMode,
		group:        opts.ConsumerGroup,
		subscriberID: opts.SubscriberID,
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, NewWatermillError(messaging.MessagingClosedErrorName, "watermill messaging provider is closed")
	}
	if sub, ok := p.subscribers[cacheKey]; ok {
		return sub, nil
	}
	engine, ok := p.engines[driver]
	if !ok {
		return nil, NewWatermillError(WatermillConfigErrorName, "unknown watermill driver", "driver", driver)
	}
	sub, err := engine.Subscriber(instance, opts, p.logger)
	if err != nil {
		return nil, err
	}
	for _, dec := range p.subDecorators {
		if dec == nil {
			continue
		}
		decorated, decErr := dec.DecorateSubscriber(brokerKey, sub)
		if decErr != nil {
			//nolint:errcheck // Best-effort cleanup of subscriber on decorator failure
			_ = sub.Close()
			return nil, decErr
		}
		if decorated != nil {
			sub = decorated
		}
	}
	p.subscribers[cacheKey] = sub
	return sub, nil
}

// WatermillBrokerPubSub is a [messaging.PubSub] handle scoped to a specific "<driver>:<instance>" target.
// Each handle tracks the subscriptions opened through it so [WatermillBrokerPubSub.Close]
// stops those subscriptions without shutting down unrelated consumers or the provider.
type WatermillBrokerPubSub struct {
	provider  *WatermillMessagingProvider
	subs      map[*RouterSubscription]struct{}
	cancels   map[uint64]context.CancelFunc
	target    string
	nextSubID uint64
	mu        sync.Mutex
	closed    bool
}

var _ messaging.PubSub = &WatermillBrokerPubSub{}

// Publish implements [messaging.Publisher].
func (b *WatermillBrokerPubSub) Publish(ctx context.Context, topic string, msg *messaging.Message, opts ...messaging.PublishOption) Error {
	if msg == nil {
		return NewWatermillError(messaging.MessagingPublishErrorName, "cannot publish nil message", "topic", topic)
	}
	return b.PublishBatch(ctx, topic, []*messaging.Message{msg}, opts...)
}

// PublishBatch implements [messaging.Publisher].
func (b *WatermillBrokerPubSub) PublishBatch(ctx context.Context, topic string, msgs []*messaging.Message, opts ...messaging.PublishOption) Error {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return NewWatermillError(messaging.MessagingClosedErrorName, "watermill broker handle is closed")
	}
	if topic == "" {
		return NewWatermillError(messaging.MessagingPublishErrorName, "topic cannot be empty")
	}
	resolved := messaging.ApplyPublishOptions(opts...)
	wmMsgs := make([]*message.Message, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return NewWatermillError(messaging.MessagingPublishErrorName, "cannot publish nil message in batch", "topic", topic)
		}
		cp := m.Copy()
		messaging.ApplyMessageMetadata(cp, resolved.Metadata)
		if ctx != nil {
			cp.SetContext(ctx)
		}
		wmMsgs[i] = ToWatermillMessage(cp)
	}

	return messaging.PublishWithTx(ctx, b.provider.txManager, resolved, func(publishCtx context.Context) Error {
		pub, err := b.provider.rawPublisher(b.target)
		if err != nil {
			return err
		}
		for _, wm := range wmMsgs {
			wm.SetContext(publishCtx)
		}
		if pubErr := pub.Publish(topic, wmMsgs...); pubErr != nil {
			return NewWatermillWrappedError(messaging.MessagingPublishErrorName, pubErr, "broker", b.target, "topic", topic)
		}
		return nil
	})
}

// Subscribe implements [messaging.Subscriber].
//
//nolint:contextcheck // Fallback to background context when caller passes nil
func (b *WatermillBrokerPubSub) Subscribe(
	ctx context.Context,
	topic string,
	handler messaging.HandlerFunc,
	opts ...messaging.SubscribeOption,
) (messaging.Subscription, Error) {
	if handler == nil {
		return nil, NewWatermillError(WatermillConfigErrorName, "handler cannot be nil", "topic", topic)
	}
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, NewWatermillError(messaging.MessagingClosedErrorName, "watermill broker handle is closed")
	}
	subCtx, subCancel := context.WithCancel(baseCtx)
	b.nextSubID++
	cancelID := b.nextSubID
	b.cancels[cancelID] = subCancel
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		delete(b.cancels, cancelID)
		b.mu.Unlock()
	}()

	resolved, err := messaging.ApplySubscribeOptions(opts...)
	if err != nil {
		subCancel()
		return nil, err
	}
	sub, err := b.provider.rawSubscriber(b.target, resolved)
	if err != nil {
		subCancel()
		return nil, err
	}
	routerSub, err := b.provider.routerMgr.addSubscription(subCtx, topic, sub, handler, b.isClosed)
	if err != nil {
		subCancel()
		return nil, err
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		//nolint:errcheck // Best-effort cleanup of subscription opened concurrently with handle Close
		_ = routerSub.Close()
		subCancel()
		return nil, NewWatermillError(messaging.MessagingClosedErrorName, "watermill broker handle is closed")
	}
	b.subs[routerSub] = struct{}{}
	b.mu.Unlock()
	routerSub.setOnClose(func() {
		subCancel()
		b.removeSub(routerSub)
	})
	return routerSub, nil
}

func (b *WatermillBrokerPubSub) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

func (b *WatermillBrokerPubSub) removeSub(sub *RouterSubscription) {
	b.mu.Lock()
	delete(b.subs, sub)
	b.mu.Unlock()
}

// Close stops all active subscriptions opened through this broker handle without
// closing unrelated handles or the underlying [WatermillMessagingProvider].
func (b *WatermillBrokerPubSub) Close() Error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	subs := b.subs
	b.subs = nil
	cancels := b.cancels
	b.cancels = nil
	b.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	for sub := range subs {
		//nolint:errcheck // RouterSubscription.Close does not return errors
		_ = sub.Close()
	}
	return nil
}
