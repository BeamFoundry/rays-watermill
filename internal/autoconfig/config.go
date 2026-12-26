package autoconfig

import (
	"time"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/router"
	. "github.com/BeamFoundry/rays/pkg/core"
)

type retryYAMLConfig struct {
	initialInterval time.Duration
	maxInterval     time.Duration
	multiplier      float64
	maxRetries      int
}

type poisonQueueYAMLConfig struct {
	topic string
}

type middlewaresYAMLConfig struct {
	poisonQueue   poisonQueueYAMLConfig
	retry         retryYAMLConfig
	timeout       time.Duration
	recoverer     bool
	correlationId bool
}

type routerYAMLConfig struct {
	middlewares  middlewaresYAMLConfig
	closeTimeout time.Duration
}

// WatermillConfigurationProperties binds `rays.watermill` YAML configuration.
type WatermillConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill"`

	primary string
	router  routerYAMLConfig
}

var _, _ = any(&WatermillConfigurationProperties{}).(Stereotype)

// ToProviderConfig converts bound YAML properties into a [*router.ProviderConfig].
func (p *WatermillConfigurationProperties) ToProviderConfig() *router.ProviderConfig {
	def := DefaultRouterConfig()
	if p == nil {
		return &router.ProviderConfig{
			Primary: "gochannel",
			Router:  def,
		}
	}
	closeTimeout := p.router.closeTimeout
	if closeTimeout <= 0 {
		closeTimeout = def.CloseTimeout
	}
	initInt := p.router.middlewares.retry.initialInterval
	if initInt <= 0 {
		initInt = def.Middlewares.Retry.InitialInterval
	}
	maxInt := p.router.middlewares.retry.maxInterval
	if maxInt <= 0 {
		maxInt = def.Middlewares.Retry.MaxInterval
	}
	mult := p.router.middlewares.retry.multiplier
	if mult <= 0 {
		mult = def.Middlewares.Retry.Multiplier
	}
	return &router.ProviderConfig{
		Primary: p.primary,
		Router: RouterConfig{
			CloseTimeout: closeTimeout,
			Middlewares: MiddlewareConfig{
				Recoverer:        p.router.middlewares.recoverer,
				CorrelationID:    p.router.middlewares.correlationId,
				Timeout:          p.router.middlewares.timeout,
				PoisonQueueTopic: p.router.middlewares.poisonQueue.topic,
				Retry: RetryMiddlewareConfig{
					MaxRetries:      p.router.middlewares.retry.maxRetries,
					InitialInterval: initInt,
					MaxInterval:     maxInt,
					Multiplier:      mult,
				},
			},
		},
	}
}
