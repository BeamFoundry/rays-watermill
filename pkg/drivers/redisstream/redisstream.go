package redisstream

import (
	"crypto/tls"
	"net"
	"strconv"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
	"github.com/ThreeDotsLabs/watermill/message"
	goredis "github.com/redis/go-redis/v9"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultHost     = "127.0.0.1"
	defaultPort     = 6379
	defaultInstance = "primary"
)

// RedisStreamConfigOverride can be implemented by a Rays Beam to customize
// Redis client options, publisher config, or subscriber config per instance.
type RedisStreamConfigOverride interface {
	RedisStreamClientOverride(instance string, options *goredis.UniversalOptions)
	RedisStreamPublisherOverride(instance string, config *redisstream.PublisherConfig)
	RedisStreamSubscriberOverride(instance string, config *redisstream.SubscriberConfig)
}

// RedisStreamTLSConfigProvider can be implemented by a Rays Beam to provide a [*tls.Config] per instance.
type RedisStreamTLSConfigProvider interface {
	RedisStreamTLSConfig(instance string) *tls.Config
}

type redisStreamInstanceConfig struct {
	host           string
	masterName     string
	username       string
	password       string
	consumerGroup  string
	oldestId       string
	fanOutOldestId string
	addrs          []string
	maxLenApprox   int64
	port           int
	db             int
}

func (c *redisStreamInstanceConfig) toUniversalOptions() *goredis.UniversalOptions {
	addrs := append([]string(nil), c.addrs...)
	if len(addrs) == 0 {
		host := c.host
		if host == "" {
			host = defaultHost
		}
		port := c.port
		if port <= 0 {
			port = defaultPort
		}
		addrs = []string{net.JoinHostPort(host, strconv.Itoa(port))}
	}
	return &goredis.UniversalOptions{
		Addrs:      addrs,
		MasterName: c.masterName,
		Username:   c.username,
		Password:   c.password,
		DB:         c.db,
	}
}

// RedisStreamConfigurationProperties binds `rays.watermill.drivers.redisstream` YAML configuration.
type RedisStreamConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill.drivers"`
	redisstream             map[string]redisStreamInstanceConfig
}

var _, _ = any(&RedisStreamConfigurationProperties{}).(Stereotype)

func (p *RedisStreamConfigurationProperties) configFor(instance string) redisStreamInstanceConfig {
	if p != nil {
		if cfg, ok := p.redisstream[instance]; ok {
			return cfg
		}
		if cfg, ok := p.redisstream[defaultInstance]; ok {
			return cfg
		}
	}
	return redisStreamInstanceConfig{}
}

var (
	newRedisClient    = goredis.NewUniversalClient
	newRedisPublisher = func(cfg redisstream.PublisherConfig, logger watermill.LoggerAdapter) (message.Publisher, error) {
		return redisstream.NewPublisher(cfg, logger)
	}
	newRedisSubscriber = func(cfg redisstream.SubscriberConfig, logger watermill.LoggerAdapter) (message.Subscriber, error) {
		return redisstream.NewSubscriber(cfg, logger)
	}
)

// Engine implements [WatermillDriverEngine] backed by Watermill Redis Streams.
type Engine struct {
	props       *RedisStreamConfigurationProperties
	override    Optional[RedisStreamConfigOverride]
	tlsProvider Optional[RedisStreamTLSConfigProvider]
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone Redis Streams [WatermillDriverEngine].
func NewEngine(
	props *RedisStreamConfigurationProperties,
	override Optional[RedisStreamConfigOverride],
	tlsProvider Optional[RedisStreamTLSConfigProvider],
) *Engine {
	return &Engine{
		props:       props,
		override:    override,
		tlsProvider: tlsProvider,
	}
}

func (e *Engine) buildClient(instance string, cfg *redisStreamInstanceConfig) goredis.UniversalClient {
	opts := cfg.toUniversalOptions()
	if tp, ok := e.tlsProvider.Get(); ok {
		if tlsCfg := tp.RedisStreamTLSConfig(instance); tlsCfg != nil {
			opts.TLSConfig = tlsCfg
		}
	}
	if ov, ok := e.override.Get(); ok {
		ov.RedisStreamClientOverride(instance, opts)
	}
	return newRedisClient(opts)
}

// Publisher implements [WatermillDriverEngine].
func (e *Engine) Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	pubCfg := redisstream.PublisherConfig{
		Client:        e.buildClient(instance, &cfg),
		DefaultMaxlen: cfg.maxLenApprox,
	}
	if ov, ok := e.override.Get(); ok {
		ov.RedisStreamPublisherOverride(instance, &pubCfg)
	}
	pub, err := newRedisPublisher(pubCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "redisstream", "instance", instance)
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
		// Empty ConsumerGroup enables Watermill Redis Streams fan-out mode.
		group = ""
	} else {
		if opts.ConsumerGroup != "" {
			group = opts.ConsumerGroup
		}
		if group == "" {
			group = "rays-" + instance
		}
	}
	subCfg := redisstream.SubscriberConfig{
		Client:         e.buildClient(instance, &cfg),
		ConsumerGroup:  group,
		Consumer:       opts.SubscriberID,
		OldestId:       cfg.oldestId,
		FanOutOldestId: cfg.fanOutOldestId,
	}
	if ov, ok := e.override.Get(); ok {
		ov.RedisStreamSubscriberOverride(instance, &subCfg)
	}
	sub, err := newRedisSubscriber(subCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "redisstream", "instance", instance)
	}
	return sub, nil
}

// RedisStreamAutoConfig registers the qualified `redisstream` [WatermillDriverEngine] Beam.
type RedisStreamAutoConfig struct {
	Configuration

	props       *RedisStreamConfigurationProperties    `@:"Inject"`
	override    Optional[RedisStreamConfigOverride]    `@:"Inject"`
	tlsProvider Optional[RedisStreamTLSConfigProvider] `@:"Inject"`
}

var _, _ = any(&RedisStreamAutoConfig{}).(Stereotype)

// RedisStream registers the qualified `redisstream` [WatermillDriverEngine].
func (a *RedisStreamAutoConfig) RedisStream(_ struct {
	Qualifier `Name:"redisstream"`
},
) WatermillDriverEngine {
	return NewEngine(a.props, a.override, a.tlsProvider)
}
