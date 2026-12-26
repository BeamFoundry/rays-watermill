package kafka

import (
	"crypto/tls"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill"
	wmkafka "github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultBroker   = "127.0.0.1:9092"
	defaultInstance = "primary"
)

// KafkaConfigOverride can be implemented by a Rays Beam to customize Watermill Kafka configs per instance.
type KafkaConfigOverride interface {
	KafkaPublisherOverride(instance string, config *wmkafka.PublisherConfig)
	KafkaSubscriberOverride(instance string, config *wmkafka.SubscriberConfig)
}

// KafkaTLSConfigProvider can be implemented by a Rays Beam to provide a [*tls.Config] per instance.
type KafkaTLSConfigProvider interface {
	KafkaTLSConfig(instance string) *tls.Config
}

type kafkaInstanceConfig struct {
	consumerGroup string
	brokers       []string
}

func (c *kafkaInstanceConfig) resolvedBrokers() []string {
	if len(c.brokers) == 0 {
		return []string{defaultBroker}
	}
	return append([]string(nil), c.brokers...)
}

// KafkaConfigurationProperties binds `rays.watermill.drivers.kafka` YAML configuration.
type KafkaConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill.drivers"`
	kafka                   map[string]kafkaInstanceConfig
}

var _, _ = any(&KafkaConfigurationProperties{}).(Stereotype)

func (p *KafkaConfigurationProperties) configFor(instance string) kafkaInstanceConfig {
	if p != nil {
		if cfg, ok := p.kafka[instance]; ok {
			return cfg
		}
		if cfg, ok := p.kafka[defaultInstance]; ok {
			return cfg
		}
	}
	return kafkaInstanceConfig{}
}

var (
	newKafkaPublisher = func(cfg wmkafka.PublisherConfig, logger watermill.LoggerAdapter) (message.Publisher, error) {
		return wmkafka.NewPublisher(cfg, logger)
	}
	newKafkaSubscriber = func(cfg wmkafka.SubscriberConfig, logger watermill.LoggerAdapter) (message.Subscriber, error) {
		return wmkafka.NewSubscriber(cfg, logger)
	}
)

// Engine implements [WatermillDriverEngine] backed by Watermill Kafka (Sarama).
type Engine struct {
	props       *KafkaConfigurationProperties
	override    Optional[KafkaConfigOverride]
	tlsProvider Optional[KafkaTLSConfigProvider]
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone Kafka [WatermillDriverEngine].
func NewEngine(
	props *KafkaConfigurationProperties,
	override Optional[KafkaConfigOverride],
	tlsProvider Optional[KafkaTLSConfigProvider],
) *Engine {
	return &Engine{
		props:       props,
		override:    override,
		tlsProvider: tlsProvider,
	}
}

func (e *Engine) saramaConfig(instance string, base func() *sarama.Config) *sarama.Config {
	if tp, ok := e.tlsProvider.Get(); ok {
		if tlsCfg := tp.KafkaTLSConfig(instance); tlsCfg != nil {
			sc := base()
			sc.Net.TLS.Enable = true
			sc.Net.TLS.Config = tlsCfg
			return sc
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
	pubCfg := wmkafka.PublisherConfig{
		Brokers:               cfg.resolvedBrokers(),
		Marshaler:             wmkafka.DefaultMarshaler{},
		OverwriteSaramaConfig: e.saramaConfig(instance, wmkafka.DefaultSaramaSyncPublisherConfig),
	}
	if ov, ok := e.override.Get(); ok {
		ov.KafkaPublisherOverride(instance, &pubCfg)
	}
	pub, err := newKafkaPublisher(pubCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "kafka", "instance", instance)
	}
	return pub, nil
}

// Subscriber implements [WatermillDriverEngine].
func (e *Engine) Subscriber(instance string, opts messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	group := cfg.consumerGroup
	if opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST {
		// Empty ConsumerGroup causes watermill-kafka to consume all partitions independently (fan-out).
		group = ""
	} else {
		if opts.ConsumerGroup != "" {
			group = opts.ConsumerGroup
		}
		if group == "" {
			group = "rays-" + instance
		}
	}
	subCfg := wmkafka.SubscriberConfig{
		Brokers:               cfg.resolvedBrokers(),
		Unmarshaler:           wmkafka.DefaultMarshaler{},
		ConsumerGroup:         group,
		OverwriteSaramaConfig: e.saramaConfig(instance, wmkafka.DefaultSaramaSubscriberConfig),
	}
	if ov, ok := e.override.Get(); ok {
		ov.KafkaSubscriberOverride(instance, &subCfg)
	}
	sub, err := newKafkaSubscriber(subCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "kafka", "instance", instance)
	}
	return sub, nil
}

// KafkaAutoConfig registers the qualified `kafka` [WatermillDriverEngine] Beam.
type KafkaAutoConfig struct {
	Configuration

	props       *KafkaConfigurationProperties    `@:"Inject"`
	override    Optional[KafkaConfigOverride]    `@:"Inject"`
	tlsProvider Optional[KafkaTLSConfigProvider] `@:"Inject"`
}

var _, _ = any(&KafkaAutoConfig{}).(Stereotype)

// Kafka registers the qualified `kafka` [WatermillDriverEngine].
func (a *KafkaAutoConfig) Kafka(_ struct {
	Qualifier `Name:"kafka"`
},
) WatermillDriverEngine {
	return NewEngine(a.props, a.override, a.tlsProvider)
}
