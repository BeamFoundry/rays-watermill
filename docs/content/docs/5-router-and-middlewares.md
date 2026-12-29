---
title: "5. Router, Middlewares & Native Watermill"
weight: 5
---

# Router, Middlewares & Native Watermill

Under the hood, every Rays Watermill subscription runs inside a managed **Watermill Router** (`*message.Router`) owned by `pkg/router.RouterManager`.

If you are new to Watermill, think of the **Router** as the central switchboard for incoming messages: it reads messages from your broker(s), passes each message through a chain of safety-net **middlewares** (panic recovery, timeouts, retries, dead-lettering, tracing), invokes your handler, and handles `Ack` / `Nack` plus graceful shutdown automatically.

---

## Built-in Middlewares & Execution Order

Configure the built-in middlewares in `application.yaml` under `rays.watermill.router.middlewares`:

```yaml
rays:
  watermill:
    router:
      closeTimeout: 30s
      middlewares:
        recoverer: true          # Catch handler panics and convert them to errors
        correlationId: true      # Propagate correlation_id metadata across messages
        timeout: 0s              # Per-message handler timeout (0s = disabled)
        retry:
          maxRetries: 0          # Number of retries after initial failure (0 = disabled)
          initialInterval: 100ms
          maxInterval: 10s
          multiplier: 2.0
        poisonQueue:
          topic: ""              # Dead-letter topic on primary broker ("" = disabled)
```

### Exact Middleware Chain Order

Middlewares execute from **outermost to innermost** in this fixed order:

```text
Incoming Message
  │
  ▼
1. CorrelationID       (attaches/propagates correlation_id metadata)
  │
  ▼
2. PoisonQueue         (dead-letters terminal failures AFTER retries exhaust;
  │                     uses PoisonQueueWithFilter to skip context.Canceled)
  ▼
3. Retry               (retries transient errors with exponential backoff)
  │
  ▼
4. Timeout             (cancels message context after configured duration)
  │
  ▼
5. Recoverer           (catches panics and turns them into errors so Retry &
  │                     PoisonQueue can handle them!)
  ▼
6. Custom Middlewares  (WatermillMiddleware Beams, including OpenTelemetry)
  │
  ▼
Your Handler
```

> **💡 Why This Order Matters:**
> - **`Recoverer` is inside `Retry` and `PoisonQueue`:** If your handler panics, `Recoverer` converts the panic into a standard error *before* `Retry` and `PoisonQueue` see it — so panics can be retried and dead-lettered cleanly instead of crashing the worker goroutine.
> - **`PoisonQueue` wraps `Retry`:** A transient failure that succeeds on retry #2 is **never** sent to the poison queue. Only after `Retry` exhausts all attempts does `PoisonQueue` publish the message to the dead-letter topic and acknowledge the original delivery.
> - **Canceled errors are NOT dead-lettered:** `PoisonQueue` uses `middleware.PoisonQueueWithFilter` to exclude errors matching `context.Canceled` (`errors.Is(err, context.Canceled)`), so handlers that propagate context cancellation during shutdown are Nacked rather than sent to the poison queue. Any other returned error that does not wrap `context.Canceled` remains eligible for dead-lettering.
> - **Single-broker scope for `poisonQueue.topic`:** The built-in `poisonQueue.topic` publishes dead-lettered messages to the `"default"` (`rays.watermill.primary`) broker. In multi-broker deployments that need per-broker dead-letter isolation, leave `poisonQueue.topic: ""` and register a custom `WatermillMiddleware` Beam.

---

## Custom Middlewares & Decorators

You can extend the router and driver pipelines simply by registering Rays Beams implementing one of three interfaces from `github.com/BeamFoundry/rays-watermill/pkg/core`:

### 1. Custom Router Middleware (`WatermillMiddleware`)

Runs on every incoming message handled by the managed router:

```go
package messaging

import (
    "github.com/ThreeDotsLabs/watermill/message"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/core"
)

type AuditMiddleware struct {
    Component

    logger Logging `@:"Inject"`
}

func (m *AuditMiddleware) Middleware() message.HandlerMiddleware {
    return func(next message.HandlerFunc) message.HandlerFunc {
        return func(msg *message.Message) ([]*message.Message, error) {
            m.logger.Debug("Processing message", "uuid", msg.UUID)
            return next(msg)
        }
    }
}

var (
    _    WatermillMiddleware = &AuditMiddleware{}
    _, _                     = any(&AuditMiddleware{}).(Stereotype)
)
```

### 2. Publisher Decorator (`WatermillPublisherDecorator`)

Wraps every driver `message.Publisher` when it is created (for example, to stamp service-wide metadata headers or collect metrics — this is how `pkg/contrib/otel` instruments publishers):

```go
package messaging

import (
    "github.com/ThreeDotsLabs/watermill/message"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    . "github.com/BeamFoundry/rays-watermill/pkg/core"
)

type ServiceHeaderDecorator struct {
    Component
}

func (d *ServiceHeaderDecorator) DecoratePublisher(broker string, pub message.Publisher) (message.Publisher, Error) {
    return message.MessageTransformPublisherDecorator(func(msg *message.Message) {
        if msg.Metadata.Get("x-service") == "" {
            msg.Metadata.Set("x-service", "orders-api")
        }
    })(pub), nil
}

var (
    _    WatermillPublisherDecorator = &ServiceHeaderDecorator{}
    _, _                             = any(&ServiceHeaderDecorator{}).(Stereotype)
)
```

### 3. Subscriber Decorator (`WatermillSubscriberDecorator`)

Wraps every driver `message.Subscriber` **before** subscriptions are opened:

```go
package messaging

import (
    "github.com/ThreeDotsLabs/watermill/message"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    . "github.com/BeamFoundry/rays-watermill/pkg/core"
)

type TenantSubscriberDecorator struct {
    Component
}

func (d *TenantSubscriberDecorator) DecorateSubscriber(broker string, sub message.Subscriber) (message.Subscriber, Error) {
    // Wrap sub (e.g., topic allowlist, topic prefixing, metrics, or message transformation)
    return sub, nil
}

var (
    _    WatermillSubscriberDecorator = &TenantSubscriberDecorator{}
    _, _                              = any(&TenantSubscriberDecorator{}).(Stereotype)
)
```

> **💧 Watermill Developer Note (Important!):** For managed subscriptions opened through `messaging.PubSub`, `messaging.Subscriber`, or `MessageListener`, always register a **`WatermillSubscriberDecorator`** Beam rather than calling `access.Router().AddSubscriberDecorators(...)`. `RouterManager` opens the underlying driver subscription *before* attaching the handler to the router (so failed `Subscribe` calls never leave orphaned handlers in Watermill's router). Only `WatermillSubscriberDecorator` wraps the driver before that backend `Subscribe` call happens.

---

## Direct Native Watermill Access (`WatermillAccess`)

When you need Watermill-specific features that go beyond the generic `rays/pkg/messaging` interfaces — such as **Watermill CQRS (`components/cqrs`)**, **Watermill Forwarder (`components/forwarder`)**, or multi-output router handlers (`router.AddHandler`) — inject `core.WatermillAccess`:

```go
package cqrsbridge

import (
    "github.com/ThreeDotsLabs/watermill/message"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    . "github.com/BeamFoundry/rays-watermill/pkg/core"
    "github.com/BeamFoundry/rays/pkg/messaging"
)

type NativeWatermillSetup struct {
    Component

    wm WatermillAccess `@:"Inject"`
}

func (s *NativeWatermillSetup) PostConstruct() Error {
    pub, err := s.wm.Publisher("default")
    if err != nil {
        return err
    }
    sub, err := s.wm.Subscriber("default", messaging.WithConsumerGroup("enricher"))
    if err != nil {
        return err
    }

    // Register a native Watermill handler that consumes from one topic and publishes to another
    s.wm.Router().AddHandler(
        "order-enricher",
        "orders.raw",
        sub,
        "orders.enriched",
        pub,
        func(msg *message.Message) ([]*message.Message, error) {
            return []*message.Message{msg.Copy()}, nil
        },
    )
    return nil
}

var _, _ = any(&NativeWatermillSetup{}).(Stereotype)
```

### `WatermillAccess` Contract & Scoped Views

| Method | Behavior |
| :--- | :--- |
| `Router() *message.Router` | Returns the active managed `*message.Router`. |
| `Publisher(name string) (message.Publisher, Error)` | Returns a scoped view over the cached, decorated driver publisher. Calling `Close()` on this view is a **no-op** so callers cannot accidentally close a shared broker connection. |
| `Subscriber(name string, opts ...messaging.SubscribeOption) (message.Subscriber, Error)` | Returns a scoped view over the cached, decorated driver subscriber. Calling `Close()` cancels only subscriptions opened through that view without closing the underlying shared driver. Forwards `SubscribeInitialize(topic)` when supported by the driver (such as SQL). |
| `Logger() watermill.LoggerAdapter` | Returns the `RaysLoggerAdapter` backed by `rays.ApplicationContext().LoggerForPackage("github.com/ThreeDotsLabs/watermill")`. |

> **💧 Watermill Developer Note — Message Conversion & Logging Helpers** (`wmcore` = `github.com/BeamFoundry/rays-watermill/pkg/core`, `rayscore` = `github.com/BeamFoundry/rays/pkg/core`):
> - `wmcore.ToWatermillMessage(msg *messaging.Message) *message.Message`
> - `wmcore.FromWatermillMessage(msg *message.Message) *messaging.Message`
> - `wmcore.WatermillLoggerPackage` (`"github.com/ThreeDotsLabs/watermill"`) and `wmcore.NewRaysLoggerAdapter(logger rayscore.Logging) *wmcore.RaysLoggerAdapter`
> - Structured errors use `wmcore.NewWatermillError` / `wmcore.NewWatermillWrappedError` with canonical error names: `WatermillError`, `WatermillConfigError`, `WatermillDriverError`, and `WatermillRouterError`.
