package nats

import (
	"crypto/tls"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	wmnats "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
	natsgo "github.com/nats-io/nats.go"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultURL            = "nats://127.0.0.1:4222"
	defaultInstance       = "primary"
	defaultAckWaitTimeout = 30 * time.Second
)

// NatsConfigOverride can be implemented by a Rays Beam to customize Watermill NATS configs per instance.
type NatsConfigOverride interface {
	NatsPublisherOverride(instance string, config *wmnats.PublisherConfig)
	NatsSubscriberOverride(instance string, config *wmnats.SubscriberConfig)
}

// NatsTLSConfigProvider can be implemented by a Rays Beam to provide a [*tls.Config] per instance.
type NatsTLSConfigProvider interface {
	NatsTLSConfig(instance string) *tls.Config
}

type natsInstanceConfig struct {
	url              string
	queueGroupPrefix string
	durablePrefix    string
	ackWaitTimeout   time.Duration
	subscribersCount int
	jetStream        bool
	autoProvision    bool
}

func (c *natsInstanceConfig) resolvedURL() string {
	if c.url == "" {
		return defaultURL
	}
	return c.url
}

func (c *natsInstanceConfig) jetStreamConfig() wmnats.JetStreamConfig {
	return wmnats.JetStreamConfig{
		Disabled:      !c.jetStream,
		AutoProvision: c.autoProvision,
		DurablePrefix: c.durablePrefix,
	}
}

// NatsConfigurationProperties binds `rays.watermill.drivers.nats` YAML configuration.
type NatsConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill.drivers"`
	nats                    map[string]natsInstanceConfig
}

var _, _ = any(&NatsConfigurationProperties{}).(Stereotype)

func (p *NatsConfigurationProperties) configFor(instance string) natsInstanceConfig {
	if p != nil {
		if cfg, ok := p.nats[instance]; ok {
			return cfg
		}
		if cfg, ok := p.nats[defaultInstance]; ok {
			return cfg
		}
	}
	return natsInstanceConfig{}
}

var (
	newNatsPublisher = func(cfg wmnats.PublisherConfig, logger watermill.LoggerAdapter) (message.Publisher, error) {
		return wmnats.NewPublisher(cfg, logger)
	}
	newNatsSubscriber = func(cfg wmnats.SubscriberConfig, logger watermill.LoggerAdapter) (message.Subscriber, error) {
		return wmnats.NewSubscriber(cfg, logger)
	}
)

// Engine implements [WatermillDriverEngine] backed by Watermill NATS (Core & JetStream).
type Engine struct {
	props       *NatsConfigurationProperties
	override    Optional[NatsConfigOverride]
	tlsProvider Optional[NatsTLSConfigProvider]
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone NATS [WatermillDriverEngine].
func NewEngine(
	props *NatsConfigurationProperties,
	override Optional[NatsConfigOverride],
	tlsProvider Optional[NatsTLSConfigProvider],
) *Engine {
	return &Engine{
		props:       props,
		override:    override,
		tlsProvider: tlsProvider,
	}
}

func (e *Engine) natsOptions(instance string) []natsgo.Option {
	if tp, ok := e.tlsProvider.Get(); ok {
		if tlsCfg := tp.NatsTLSConfig(instance); tlsCfg != nil {
			return []natsgo.Option{natsgo.Secure(tlsCfg)}
		}
	}
	return nil
}

// Publisher implements [WatermillDriverEngine].
func (e *Engine) Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	pubCfg := wmnats.PublisherConfig{
		URL:         cfg.resolvedURL(),
		NatsOptions: e.natsOptions(instance),
		Marshaler:   &wmnats.NATSMarshaler{},
		JetStream:   cfg.jetStreamConfig(),
	}
	if ov, ok := e.override.Get(); ok {
		ov.NatsPublisherOverride(instance, &pubCfg)
	}
	pub, err := newNatsPublisher(pubCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "nats", "instance", instance)
	}
	return pub, nil
}

// Subscriber implements [WatermillDriverEngine].
func (e *Engine) Subscriber(instance string, opts messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	queuePrefix := cfg.queueGroupPrefix
	subCount := cfg.subscribersCount
	if subCount <= 0 {
		subCount = 1
	}
	if opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST {
		// Force a single ungrouped subscription in BROADCAST mode so one logical
		// broadcast subscriber does not receive duplicate copies per worker.
		queuePrefix = ""
		subCount = 1
	} else {
		if opts.ConsumerGroup != "" {
			queuePrefix = opts.ConsumerGroup
		}
		if queuePrefix == "" {
			queuePrefix = "rays-" + instance
		}
	}
	ackWait := cfg.ackWaitTimeout
	if ackWait <= 0 {
		ackWait = defaultAckWaitTimeout
	}
	subCfg := wmnats.SubscriberConfig{
		URL:              cfg.resolvedURL(),
		QueueGroupPrefix: queuePrefix,
		SubscribersCount: subCount,
		AckWaitTimeout:   ackWait,
		NatsOptions:      e.natsOptions(instance),
		Unmarshaler:      &wmnats.NATSMarshaler{},
		JetStream:        cfg.jetStreamConfig(),
	}
	if ov, ok := e.override.Get(); ok {
		ov.NatsSubscriberOverride(instance, &subCfg)
	}
	sub, err := newNatsSubscriber(subCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "nats", "instance", instance)
	}
	return sub, nil
}

// NatsAutoConfig registers the qualified `nats` [WatermillDriverEngine] Beam.
type NatsAutoConfig struct {
	Configuration

	props       *NatsConfigurationProperties    `@:"Inject"`
	override    Optional[NatsConfigOverride]    `@:"Inject"`
	tlsProvider Optional[NatsTLSConfigProvider] `@:"Inject"`
}

var _, _ = any(&NatsAutoConfig{}).(Stereotype)

// Nats registers the qualified `nats` [WatermillDriverEngine].
func (a *NatsAutoConfig) Nats(_ struct {
	Qualifier `Name:"nats"`
},
) WatermillDriverEngine {
	return NewEngine(a.props, a.override, a.tlsProvider)
}
