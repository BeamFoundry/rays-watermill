package gochannel

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/gochannel"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultInstance       = "primary"
	defaultCompetingGroup = "default"
	defaultOutputBuffer   = int64(64)
)

// GoChannelConfigOverride can be implemented by a Rays Beam to customize [gochannel.Config] per instance.
type GoChannelConfigOverride interface {
	GoChannelConfigOverride(instance string, config *gochannel.Config)
}

type goChannelInstanceConfig struct {
	outputChannelBuffer            int64
	persistent                     bool
	blockPublishUntilSubscriberAck bool
}

func (c *goChannelInstanceConfig) toConfig() gochannel.Config {
	buf := c.outputChannelBuffer
	if buf <= 0 {
		buf = defaultOutputBuffer
	}
	return gochannel.Config{
		OutputChannelBuffer:            buf,
		Persistent:                     c.persistent,
		BlockPublishUntilSubscriberAck: c.blockPublishUntilSubscriberAck,
	}
}

// GoChannelConfigurationProperties binds `rays.watermill.drivers.gochannel` YAML configuration.
type GoChannelConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill.drivers"`
	gochannel               map[string]goChannelInstanceConfig
}

var _, _ = any(&GoChannelConfigurationProperties{}).(Stereotype)

func (p *GoChannelConfigurationProperties) configFor(instance string) gochannel.Config {
	if p != nil {
		if cfg, ok := p.gochannel[instance]; ok {
			return cfg.toConfig()
		}
		if cfg, ok := p.gochannel[defaultInstance]; ok {
			return cfg.toConfig()
		}
	}
	var def goChannelInstanceConfig
	return def.toConfig()
}

type groupKey struct {
	topic string
	group string
}

type competingGroup struct {
	upstream <-chan *message.Message
	cancel   context.CancelFunc
	workers  int
}

// workerMsgContext ties a forwarded message's cancellation, deadline, and primary values
// to the receiving worker's context while preserving fallback values from the message's
// original context (for example when PreserveContext is enabled).
//
//nolint:containedctx // Intentional composite context.Context implementation
type workerMsgContext struct {
	context.Context
	fallback context.Context
}

func (c *workerMsgContext) Value(key any) any {
	if v := c.Context.Value(key); v != nil {
		return v
	}
	return c.fallback.Value(key)
}

type sharedChannel struct {
	engine   *Engine
	ch       *gochannel.GoChannel
	groups   map[groupKey]*competingGroup
	instance string
	mu       sync.Mutex
	refs     int
	closed   bool
}

func (sc *sharedChannel) release() error {
	sc.engine.mu.Lock()
	sc.refs--
	if sc.refs > 0 || sc.closed {
		sc.engine.mu.Unlock()
		return nil
	}
	sc.closed = true
	if sc.engine.channels[sc.instance] == sc {
		delete(sc.engine.channels, sc.instance)
	}
	sc.engine.mu.Unlock()

	sc.mu.Lock()
	sc.groups = nil
	sc.mu.Unlock()
	//nolint:wrapcheck // Transparently forwards underlying Watermill GoChannel Close error
	return sc.ch.Close()
}

var subscribeGoChannel = func(ch *gochannel.GoChannel, ctx context.Context, topic string) (<-chan *message.Message, error) {
	return ch.Subscribe(ctx, topic)
}

func (sc *sharedChannel) subscribeCompeting(ctx context.Context, topic, group string) (<-chan *message.Message, error) {
	key := groupKey{topic: topic, group: group}

	sc.mu.Lock()
	if sc.groups == nil {
		sc.mu.Unlock()
		return nil, errors.New("gochannel shared channel is closed")
	}
	cg, ok := sc.groups[key]
	if !ok {
		groupCtx, groupCancel := context.WithCancel(context.Background())
		//nolint:contextcheck // Upstream group subscription intentionally outlives individual worker contexts
		upstream, err := subscribeGoChannel(sc.ch, groupCtx, topic)
		if err != nil {
			sc.mu.Unlock()
			groupCancel()
			return nil, err
		}
		cg = &competingGroup{
			upstream: upstream,
			cancel:   groupCancel,
		}
		sc.groups[key] = cg
	}
	cg.workers++
	sc.mu.Unlock()

	out := make(chan *message.Message)
	go func() {
		defer func() {
			close(out)
			sc.leaveGroup(key, cg)
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, open := <-cg.upstream:
				if !open {
					return
				}
				origCtx := msg.Context()
				derivedCtx, derivedCancel := context.WithCancel(ctx)
				//nolint:contextcheck // Propagates upstream message Ack/Nack cancellation into worker-derived context
				stop := context.AfterFunc(origCtx, derivedCancel)
				context.AfterFunc(derivedCtx, func() { stop() })
				go func() {
					select {
					case <-msg.Acked():
					case <-msg.Nacked():
					case <-derivedCtx.Done():
					}
					derivedCancel()
				}()
				//nolint:contextcheck // workerMsgContext inherits derivedCtx cancellation, deadline, and values
				msg.SetContext(&workerMsgContext{
					Context:  derivedCtx,
					fallback: origCtx,
				})
				select {
				case out <- msg:
				case <-ctx.Done():
					msg.Nack()
					return
				}
			}
		}
	}()
	return out, nil
}

func (sc *sharedChannel) leaveGroup(key groupKey, cg *competingGroup) {
	sc.mu.Lock()
	cg.workers--
	var cancel context.CancelFunc
	if cg.workers == 0 {
		if sc.groups != nil && sc.groups[key] == cg {
			delete(sc.groups, key)
		}
		cancel = cg.cancel
	}
	sc.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

type publisherHandle struct {
	sc     *sharedChannel
	closed atomic.Bool
}

func (h *publisherHandle) Publish(topic string, messages ...*message.Message) error {
	if h.closed.Load() {
		return errors.New("gochannel publisher handle is closed")
	}
	//nolint:wrapcheck // Transparently forwards underlying Watermill GoChannel Publish error
	return h.sc.ch.Publish(topic, messages...)
}

func (h *publisherHandle) Close() error {
	if h.closed.Swap(true) {
		return nil
	}
	return h.sc.release()
}

type subscriberHandle struct {
	sc      *sharedChannel
	cancels map[uint64]context.CancelFunc
	opts    messaging.SubscribeOptions
	nextID  uint64
	mu      sync.Mutex
	closed  bool
}

func (h *subscriberHandle) Subscribe(ctx context.Context, topic string) (<-chan *message.Message, error) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, errors.New("gochannel subscriber handle is closed")
	}
	subCtx, subCancel := context.WithCancel(ctx)
	h.nextID++
	id := h.nextID
	h.cancels[id] = subCancel
	h.mu.Unlock()

	context.AfterFunc(subCtx, func() {
		h.removeCancel(id)
	})

	var (
		ch  <-chan *message.Message
		err error
	)
	if h.opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST {
		ch, err = subscribeGoChannel(h.sc.ch, subCtx, topic)
	} else {
		group := h.opts.ConsumerGroup
		if group == "" {
			group = defaultCompetingGroup
		}
		ch, err = h.sc.subscribeCompeting(subCtx, topic, group)
	}
	if err != nil {
		subCancel()
		return nil, err
	}
	return ch, nil
}

func (h *subscriberHandle) removeCancel(id uint64) {
	h.mu.Lock()
	delete(h.cancels, id)
	h.mu.Unlock()
}

func (h *subscriberHandle) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	cancels := h.cancels
	h.cancels = nil
	h.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	return h.sc.release()
}

// Engine implements [WatermillDriverEngine] backed by Watermill's in-process [gochannel.GoChannel]
// with reference-counted shared instances and group-aware competing-consumer delivery.
type Engine struct {
	props    *GoChannelConfigurationProperties
	channels map[string]*sharedChannel
	override Optional[GoChannelConfigOverride]
	mu       sync.Mutex
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone gochannel [WatermillDriverEngine].
func NewEngine(props *GoChannelConfigurationProperties, override Optional[GoChannelConfigOverride]) *Engine {
	return &Engine{
		props:    props,
		override: override,
		channels: make(map[string]*sharedChannel),
	}
}

func (e *Engine) acquire(instance string, logger watermill.LoggerAdapter) *sharedChannel {
	if instance == "" {
		instance = defaultInstance
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if sc, ok := e.channels[instance]; ok {
		sc.refs++
		return sc
	}
	cfg := e.props.configFor(instance)
	if ov, ok := e.override.Get(); ok {
		ov.GoChannelConfigOverride(instance, &cfg)
	}
	if logger == nil {
		logger = watermill.NopLogger{}
	}
	ch := gochannel.NewGoChannel(cfg, logger)
	sc := &sharedChannel{
		engine:   e,
		instance: instance,
		ch:       ch,
		groups:   make(map[groupKey]*competingGroup),
		refs:     1,
	}
	e.channels[instance] = sc
	return sc
}

// Publisher implements [WatermillDriverEngine].
func (e *Engine) Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error) {
	return &publisherHandle{sc: e.acquire(instance, logger)}, nil
}

// Subscriber implements [WatermillDriverEngine].
func (e *Engine) Subscriber(instance string, opts messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error) {
	return &subscriberHandle{
		sc:      e.acquire(instance, logger),
		cancels: make(map[uint64]context.CancelFunc),
		opts:    opts,
	}, nil
}

// GoChannelAutoConfig registers the built-in `gochannel` [WatermillDriverEngine] Beam.
type GoChannelAutoConfig struct {
	Configuration

	props    *GoChannelConfigurationProperties `@:"Inject"`
	override Optional[GoChannelConfigOverride] `@:"Inject"`
}

var _, _ = any(&GoChannelAutoConfig{}).(Stereotype)

// GoChannel registers the qualified `gochannel` [WatermillDriverEngine].
func (a *GoChannelAutoConfig) GoChannel(_ struct {
	Qualifier `Name:"gochannel"`
},
) WatermillDriverEngine {
	return NewEngine(a.props, a.override)
}
