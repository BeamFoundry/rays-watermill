package amqp

import (
	"crypto/tls"

	"github.com/ThreeDotsLabs/watermill"
	wmamqp "github.com/ThreeDotsLabs/watermill-amqp/v3/pkg/amqp"
	"github.com/ThreeDotsLabs/watermill/message"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultURL      = "amqp://127.0.0.1:5672/"
	defaultInstance = "primary"
)

// AMQPConfigOverride can be implemented by a Rays Beam to customize [wmamqp.Config] per instance.
type AMQPConfigOverride interface {
	AMQPConfigOverride(instance string, config *wmamqp.Config)
}

// AMQPTLSConfigProvider can be implemented by a Rays Beam to provide a [*tls.Config] per instance.
type AMQPTLSConfigProvider interface {
	AMQPTLSConfig(instance string) *tls.Config
}

type amqpInstanceConfig struct {
	url          string
	exchangeType string
}

func (c *amqpInstanceConfig) resolvedURL() string {
	if c.url == "" {
		return defaultURL
	}
	return c.url
}

// AMQPConfigurationProperties binds `rays.watermill.drivers.amqp` YAML configuration.
type AMQPConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill.drivers"`
	amqp                    map[string]amqpInstanceConfig
}

var _, _ = any(&AMQPConfigurationProperties{}).(Stereotype)

func (p *AMQPConfigurationProperties) configFor(instance string) amqpInstanceConfig {
	if p != nil {
		if cfg, ok := p.amqp[instance]; ok {
			return cfg
		}
		if cfg, ok := p.amqp[defaultInstance]; ok {
			return cfg
		}
	}
	return amqpInstanceConfig{}
}

var (
	newAMQPPublisher = func(cfg wmamqp.Config, logger watermill.LoggerAdapter) (message.Publisher, error) {
		return wmamqp.NewPublisher(cfg, logger)
	}
	newAMQPSubscriber = func(cfg wmamqp.Config, logger watermill.LoggerAdapter) (message.Subscriber, error) {
		return wmamqp.NewSubscriber(cfg, logger)
	}
)

// Engine implements [WatermillDriverEngine] backed by Watermill AMQP / RabbitMQ.
type Engine struct {
	props       *AMQPConfigurationProperties
	override    Optional[AMQPConfigOverride]
	tlsProvider Optional[AMQPTLSConfigProvider]
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone AMQP [WatermillDriverEngine].
func NewEngine(
	props *AMQPConfigurationProperties,
	override Optional[AMQPConfigOverride],
	tlsProvider Optional[AMQPTLSConfigProvider],
) *Engine {
	return &Engine{
		props:       props,
		override:    override,
		tlsProvider: tlsProvider,
	}
}

func (e *Engine) applyCommonConfig(instance string, cfg *amqpInstanceConfig, amqpCfg *wmamqp.Config) {
	if cfg.exchangeType != "" {
		amqpCfg.Exchange.Type = cfg.exchangeType
	}
	if tp, ok := e.tlsProvider.Get(); ok {
		if tlsCfg := tp.AMQPTLSConfig(instance); tlsCfg != nil {
			amqpCfg.Connection.TLSConfig = tlsCfg
		}
	}
	if ov, ok := e.override.Get(); ok {
		ov.AMQPConfigOverride(instance, amqpCfg)
	}
}

// Publisher implements [WatermillDriverEngine].
func (e *Engine) Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	amqpCfg := wmamqp.NewDurablePubSubConfig(cfg.resolvedURL(), nil)
	e.applyCommonConfig(instance, &cfg, &amqpCfg)
	pub, err := newAMQPPublisher(amqpCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "amqp", "instance", instance)
	}
	return pub, nil
}

// Subscriber implements [WatermillDriverEngine].
func (e *Engine) Subscriber(instance string, opts messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	var amqpCfg wmamqp.Config
	switch {
	case opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST:
		suffix := opts.SubscriberID
		if suffix == "" {
			suffix = watermill.NewUUID()
		}
		amqpCfg = wmamqp.NewDurablePubSubConfig(cfg.resolvedURL(), wmamqp.GenerateQueueNameTopicNameWithSuffix(suffix))
		amqpCfg.Queue.Durable = false
		amqpCfg.Queue.AutoDelete = true
	case opts.ConsumerGroup != "":
		amqpCfg = wmamqp.NewDurablePubSubConfig(cfg.resolvedURL(), wmamqp.GenerateQueueNameTopicNameWithSuffix(opts.ConsumerGroup))
	default:
		amqpCfg = wmamqp.NewDurablePubSubConfig(cfg.resolvedURL(), wmamqp.GenerateQueueNameTopicName)
	}
	e.applyCommonConfig(instance, &cfg, &amqpCfg)
	sub, err := newAMQPSubscriber(amqpCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "amqp", "instance", instance)
	}
	return sub, nil
}

// AMQPAutoConfig registers the qualified `amqp` [WatermillDriverEngine] Beam.
type AMQPAutoConfig struct {
	Configuration

	props       *AMQPConfigurationProperties    `@:"Inject"`
	override    Optional[AMQPConfigOverride]    `@:"Inject"`
	tlsProvider Optional[AMQPTLSConfigProvider] `@:"Inject"`
}

var _, _ = any(&AMQPAutoConfig{}).(Stereotype)

// AMQP registers the qualified `amqp` [WatermillDriverEngine].
func (a *AMQPAutoConfig) AMQP(_ struct {
	Qualifier `Name:"amqp"`
},
) WatermillDriverEngine {
	return NewEngine(a.props, a.override, a.tlsProvider)
}
