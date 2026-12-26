package gochannel

import (
	"sync"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/gochannel"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultInstance     = "primary"
	defaultOutputBuffer = int64(64)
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

// Engine implements [WatermillDriverEngine] backed by Watermill's in-process [gochannel.GoChannel].
type Engine struct {
	props    *GoChannelConfigurationProperties
	channels map[string]*gochannel.GoChannel
	override Optional[GoChannelConfigOverride]
	mu       sync.Mutex
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone gochannel [WatermillDriverEngine].
func NewEngine(props *GoChannelConfigurationProperties, override Optional[GoChannelConfigOverride]) *Engine {
	return &Engine{
		props:    props,
		override: override,
		channels: make(map[string]*gochannel.GoChannel),
	}
}

func (e *Engine) getOrCreate(instance string, logger watermill.LoggerAdapter) *gochannel.GoChannel {
	if instance == "" {
		instance = defaultInstance
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if ch, ok := e.channels[instance]; ok {
		return ch
	}
	cfg := e.props.configFor(instance)
	if ov, ok := e.override.Get(); ok {
		ov.GoChannelConfigOverride(instance, &cfg)
	}
	if logger == nil {
		logger = watermill.NopLogger{}
	}
	ch := gochannel.NewGoChannel(cfg, logger)
	e.channels[instance] = ch
	return ch
}

// Publisher implements [WatermillDriverEngine].
func (e *Engine) Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error) {
	return e.getOrCreate(instance, logger), nil
}

// Subscriber implements [WatermillDriverEngine].
func (e *Engine) Subscriber(instance string, _ messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error) {
	return e.getOrCreate(instance, logger), nil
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
