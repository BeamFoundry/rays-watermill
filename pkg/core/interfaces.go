package core

import (
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"

	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

// WatermillDriverEngine is implemented by Watermill driver packages (built-in gochannel
// and external sub-modules) and registered in Rays by Qualifier (e.g., "gochannel",
// "redisstream", "nats", "kafka", "amqp", "sql", "googlecloud", "aws").
type WatermillDriverEngine interface {
	// Publisher constructs or returns a Watermill [message.Publisher] for instance.
	Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error)
	// Subscriber constructs or returns a Watermill [message.Subscriber] for instance honoring opts
	// (including BROADCAST vs COMPETING delivery modes and consumer group selection).
	Subscriber(instance string, opts messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error)
}

// WatermillMiddleware is implemented by custom Rays Beams to register additional
// [message.HandlerMiddleware] on the managed Watermill [message.Router].
type WatermillMiddleware interface {
	Middleware() message.HandlerMiddleware
}

// WatermillPublisherDecorator wraps Watermill publishers created by drivers
// (for example, to add OpenTelemetry tracing/metrics or custom metadata injection).
type WatermillPublisherDecorator interface {
	DecoratePublisher(broker string, pub message.Publisher) (message.Publisher, Error)
}

// WatermillSubscriberDecorator wraps Watermill subscribers created by drivers.
type WatermillSubscriberDecorator interface {
	DecorateSubscriber(broker string, sub message.Subscriber) (message.Subscriber, Error)
}

// WatermillAccess provides direct access to the underlying Watermill [message.Router],
// [message.Publisher], [message.Subscriber], and [watermill.LoggerAdapter] for callers
// that require native Watermill APIs (e.g., CQRS, forwarder, or custom router handlers).
//
// Publishers and subscribers returned by [WatermillAccess] are scoped views over
// provider-owned driver resources: closing a subscriber view cancels subscriptions opened
// through that view without closing the underlying shared driver, and publisher view Close
// is a no-op; driver lifecycle closure is managed centrally by the provider.
//
// Note: for managed subscriptions opened through [messaging.PubSub] / [messaging.Subscriber]
// or declarative MessageListeners, register a [WatermillSubscriberDecorator] Beam rather than
// calling Router().AddSubscriberDecorators so decoration wraps the driver before backend
// subscription opens.
type WatermillAccess interface {
	Router() *message.Router
	Publisher(name string) (message.Publisher, Error)
	Subscriber(name string, opts ...messaging.SubscribeOption) (message.Subscriber, Error)
	Logger() watermill.LoggerAdapter
}

// RetryMiddlewareConfig configures Watermill's built-in Retry middleware.
type RetryMiddlewareConfig struct {
	MaxRetries      int
	InitialInterval time.Duration
	MaxInterval     time.Duration
	Multiplier      float64
}

// MiddlewareConfig configures built-in middlewares installed on the Watermill router.
type MiddlewareConfig struct {
	// PoisonQueueTopic enables the router-level PoisonQueue middleware targeting this topic
	// on the default/primary broker. Multi-broker deployments requiring per-broker dead-letter
	// isolation should leave this empty and register a custom [WatermillMiddleware].
	PoisonQueueTopic string
	Timeout          time.Duration
	Retry            RetryMiddlewareConfig
	Recoverer        bool
	CorrelationID    bool
}

// RouterConfig configures the managed Watermill [message.Router].
type RouterConfig struct {
	Middlewares  MiddlewareConfig
	CloseTimeout time.Duration
}

// DefaultRouterConfig returns sensible default router and middleware settings.
func DefaultRouterConfig() RouterConfig {
	return RouterConfig{
		CloseTimeout: 30 * time.Second,
		Middlewares: MiddlewareConfig{
			Recoverer:     true,
			CorrelationID: true,
			Retry: RetryMiddlewareConfig{
				InitialInterval: 100 * time.Millisecond,
				MaxInterval:     10 * time.Second,
				Multiplier:      2.0,
			},
		},
	}
}
