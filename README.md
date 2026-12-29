# BeamFoundry Rays Watermill 🚀

**This is an extract of the full documentation available at [rays.bfdy.dev](https://rays.bfdy.dev/rays-watermill/).**

**Rays Watermill** seamlessly integrates [ThreeDotsLabs Watermill](https://watermill.io/) with the **Rays IoC Container** and its backend-agnostic `github.com/BeamFoundry/rays/pkg/messaging` abstractions.

By bringing Watermill into the IoC ecosystem, you can publish and consume messages with clean dependency injection, declarative listeners, YAML-driven configuration, modular broker drivers, built-in reliability middlewares, and zero-code OpenTelemetry instrumentation.

## Introduction and Architecture

If you are new to Pub/Sub messaging, only five concepts matter: a **Message** (ID + payload + metadata + context), a **Topic** (named channel), a **Broker** (transport backend), **Ack/Nack** (returning `nil` acknowledges the message; returning an error negatively acknowledges it, allowing broker redelivery depending on the driver, or running `Retry` / `PoisonQueue` middlewares when configured), and **Delivery Mode** (`COMPETING` load-balances across workers in a group; `BROADCAST` delivers every message to every subscriber).

**Rays Watermill** treats messaging as first-class IoC components:

1. **Backend-Agnostic Application Code:** Develop and test with the built-in in-process `gochannel` driver (or `rays/pkg/messaging.FakePubSub`), then switch to Redis Streams, NATS, Kafka, AMQP, SQL, Google Cloud Pub/Sub, or AWS SQS/SNS via YAML configuration without rewriting services.
2. **Centralized Lifecycle:** An internal `BeamRunner` starts the managed Watermill router during `ctx.Run()`, and a `PreDestroy` hook gracefully drains active handlers and closes driver connections on shutdown.
3. **Declarative Listeners & Refs:** Annotate singleton Beam methods with `messaging.MessageListener` or struct fields with `@:"Topic{...}"` / `@:"Broker{...}"` instead of writing manual subscription boilerplate.
4. **Native Watermill Escape Hatch:** Inject `WatermillAccess` whenever you need direct access to `*message.Router`, native `message.Publisher`/`Subscriber` views, or `watermill.LoggerAdapter`.

> **💧 Watermill Developer Note:** Familiar Watermill primitives map cleanly: `message.NewRouter` is owned by `RouterManager` (with an internal keepalive sentinel so stopping the last user subscription never terminates the router); `router.AddMiddleware` is driven by YAML + `WatermillMiddleware` Beams; and driver decoration uses `WatermillPublisherDecorator` / `WatermillSubscriberDecorator` Beams.

## Quickstart and Setup

### 📦 Installation

```bash
go get github.com/BeamFoundry/rays-watermill
```

### The Entrypoint

Underscore-import `github.com/BeamFoundry/rays-watermill` in your `main.go`. This loads the default embedded `watermill.yaml`, registers the built-in `gochannel` driver, and wires `MessagingProvider`, `PubSub`, `WatermillAccess`, and lifecycle hooks automatically:

```go
package main

import (
    "os"

    "github.com/BeamFoundry/rays"

    // Auto-configures Watermill, the managed Router, and the built-in gochannel driver
    _ "github.com/BeamFoundry/rays-watermill"

    // Underscore-import your application packages so their Stereotypes are scanned
    _ "myrepo/myapp/pkg/orders"
)

func main() {
    ctx := rays.ApplicationContext()

    if err := ctx.Initialize(); err != nil {
        err.LogErrorWithStackTrace()
        os.Exit(1)
    }

    // Starts the managed Watermill router and blocks until SIGINT/SIGTERM,
    // then gracefully drains active handlers and closes broker connections.
    ctx.Run()
}
```

## Declarative Messaging (`MessageListener` & `MessagingRefs`)

### Declarative Listeners (`MessageListener`)

Add an anonymous struct embedding `messaging.MessageListener` as the **first parameter** of a public method on any singleton `Stereotype` Beam. Supported tags are `Topic` (required), `Broker` (default `"default"`), `Group` (competing consumer group), and `Broadcast` (`"true"` for fan-out; mutually exclusive with `Group`):

```go
package orders

import (
    "context"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    "github.com/BeamFoundry/rays/pkg/messaging"
)

type OrderCreated struct {
    OrderID string `json:"orderId"`
    Total   int    `json:"total"`
}

type OrderNotifications struct {
    Service

    logger Logging `@:"Inject"`
}

// Competing consumer in group "notifications" on the default broker
func (n *OrderNotifications) OnOrderCreated(
    _ struct {
        messaging.MessageListener `Topic:"orders.created" Group:"notifications"`
    },
    ctx context.Context,
    event OrderCreated,
) Error {
    n.logger.InfoContext(ctx, "Order received", "orderId", event.OrderID, "total", event.Total)
    return nil // nil = Ack; non-nil error = Nack (redelivery depends on driver; Retry/PoisonQueue require configuration)
}

var _, _ = any(&OrderNotifications{}).(Stereotype)
```

Supported handler signatures (returning nothing, `error`, or `lang.Error`):
- `(ctx context.Context, msg *messaging.Message)` / `(msg *messaging.Message)`
- `(ctx context.Context, payload T)` / `(payload T)` (decoded via the registered `messaging.Marshaler`, defaulting to JSON)

### Declarative Refs (`MessagingRefs`) & Transactional Publishing

Embed `messaging.MessagingRefs` to bind typed `TopicRef[T]` and broker handles (`PubSubRef`, `PublisherRef`, `SubscriberRef`) via struct tags. Set `afterCommit=true` (or pass `messaging.WithAfterCommit()`) to defer publishing until the active Rays `TransactionManager` commits:

```go
type OrderService struct {
    Service
    messaging.MessagingRefs

    txManager   TransactionManager               `@:"Inject"`
    orderEvents messaging.TopicRef[OrderCreated] `@:"Topic{name=orders.created,afterCommit=true}"`
    // Eagerly bound at Initialize(): requires blank-importing _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/kafka" (see Messaging Drivers below)
    analytics   messaging.PublisherRef           `@:"Broker{kafka:analytics}"`
}

func (s *OrderService) CreateOrder(ctx context.Context, id string, total int) Error {
    return s.txManager.Transactional(func() Error {
        // ... save order to DB ...
        // Published via TransactionManager.AfterCommit only if the transaction commits
        return s.orderEvents.Publish(ctx, OrderCreated{OrderID: id, Total: total})
    })
}
```

> **⚠️ Best-Effort Post-Commit Delivery:** `WithAfterCommit()` ensures rolled-back transactions never publish and consumers only see committed state, but broker errors occurring *after* commit cannot roll back an already-committed database transaction. Use a transactional outbox when guaranteed delivery is required.

## Router, Middlewares & Native Watermill

### Built-in Middleware Execution Order

The managed Watermill router executes middlewares from **outermost to innermost**:

`CorrelationID` → `PoisonQueue` → `Retry` → `Timeout` → `Recoverer` → Custom `WatermillMiddleware` Beams (including OpenTelemetry) → Your Handler

- **`Recoverer` sits inside `Retry` and `PoisonQueue`** so panics become errors that can be retried and dead-lettered cleanly.
- **`PoisonQueue` wraps `Retry`** so transient errors recovered on retry are never sent to the poison queue, and uses `PoisonQueueWithFilter` to exclude `context.Canceled` during clean shutdowns. `poisonQueue.topic` targets the `"default"` (`rays.watermill.primary`) broker.

### Extending with Custom Beams & `WatermillAccess`

Register Rays Beams implementing:
- `core.WatermillMiddleware` (`Middleware() message.HandlerMiddleware`)
- `core.WatermillPublisherDecorator` (`DecoratePublisher(broker string, pub message.Publisher) (message.Publisher, Error)`)
- `core.WatermillSubscriberDecorator` (`DecorateSubscriber(broker string, sub message.Subscriber) (message.Subscriber, Error)`)

> **💧 Watermill Developer Note:** For managed subscriptions (`PubSub`, `Subscriber`, `MessageListener`), always use a `WatermillSubscriberDecorator` Beam rather than `WatermillAccess.Router().AddSubscriberDecorators(...)` so decoration wraps the driver *before* the backend subscription opens.

For native Watermill features (such as CQRS or Forwarder), inject `core.WatermillAccess` to obtain `Router()`, scoped `Publisher(name)` / `Subscriber(name, opts...)` views, and `Logger()` (backed by `rays.ApplicationContext().LoggerForPackage("github.com/ThreeDotsLabs/watermill")`, tunable under `rays.logging.loggers`).

## Application Configuration

### Default Embedded Configuration

At module initialization, Rays Watermill registers the following default `watermill.yaml`:

```yaml
rays:
  watermill:
    enabled: true
    primary: gochannel
    router:
      closeTimeout: 30s
      middlewares:
        recoverer: true
        correlationId: true
        timeout: 0s
        retry:
          maxRetries: 0
          initialInterval: 100ms
          maxInterval: 10s
          multiplier: 2.0
        poisonQueue:
          topic: ""
    drivers:
      gochannel:
        primary:
          outputChannelBuffer: 64
          persistent: false
          blockPublishUntilSubscriberAck: false
      redisstream:
        primary:
          host: 127.0.0.1
          port: 6379
          addrs: []
          masterName: ""
          username: ""
          password: ""
          db: 0
          consumerGroup: ""
          maxLenApprox: 0
      nats:
        primary:
          url: "nats://127.0.0.1:4222"
          clusterId: ""
          queueGroupPrefix: ""
          subscribersCount: 1
          ackWaitTimeout: 30s
          jetStream: false
      kafka:
        primary:
          brokers: ["127.0.0.1:9092"]
          consumerGroup: ""
      amqp:
        primary:
          url: "amqp://127.0.0.1:5672/"
          exchangeType: "topic"
      sql:
        primary:
          driver: "postgres"
          dsn: ""
          schemaAdapter: "postgres"
          autoInitializeSchema: true
          pollInterval: 1s
          consumerGroup: ""
      googlecloud:
        primary:
          projectId: ""
      aws:
        primary:
          region: "us-east-1"
          endpoint: ""
          mode: "sqs"
    otel:
      withoutMetrics: false
      withoutTraces: false
```

### Multiple Broker Instances

Define multiple instances under `rays.watermill.drivers.<driver>.<instance>` in `application.yaml` (or duplicate the default config tree via `ctx.CopyDefaultConfig("rays.watermill.drivers.redisstream.primary", "rays.watermill.drivers.redisstream.cache")` before `ctx.Initialize()`), and reference them anywhere using `<driver>:<instance>` (e.g. `redisstream:cache`, `kafka:orders`).

## Messaging Drivers

Only `gochannel` is bundled in the root module. Install and underscore-import any external driver sub-module you need:

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream
```

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream"
)
```

| Driver | Sub-Module | `BROADCAST` Support | Programmatic Interfaces |
| :--- | :--- | :---: | :--- |
| **GoChannel** | Built-in (`root`) | Yes | `GoChannelConfigOverride` |
| **Redis Streams** | `pkg/drivers/redisstream` | Yes | `RedisStreamConfigOverride`, `RedisStreamTLSConfigProvider` |
| **NATS** | `pkg/drivers/nats` | Yes | `NatsConfigOverride`, `NatsTLSConfigProvider` |
| **Kafka** | `pkg/drivers/kafka` | Yes | `KafkaConfigOverride`, `KafkaTLSConfigProvider` |
| **AMQP / RabbitMQ** | `pkg/drivers/amqp` | Yes | `AMQPConfigOverride`, `AMQPTLSConfigProvider` |
| **SQL** | `pkg/drivers/sql` | `postgres`/`mysql` only (`*-queue` rejects it) | `SQLConfigOverride`, `SQLDBProvider` |
| **Google Cloud Pub/Sub** | `pkg/drivers/googlecloud` | Yes | `GoogleCloudConfigOverride` |
| **AWS SQS / SNS** | `pkg/drivers/aws` | `mode: sns` only (`mode: sqs` rejects it) | `AWSConfigOverride` |

## OpenTelemetry Observability

Register automatic W3C `TraceContext + Baggage` propagation, producer/consumer spans (`messaging.publish <topic>`, `messaging.process <topic>`), and `rays.messaging.*` metrics with a single blank import:

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/contrib/otel
```

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/contrib/otel"
)
```

> **⚠️ Telemetry SDK Prerequisite:** Blank-importing `pkg/contrib/otel` registers the instrumentation and automatically defaults to W3C `TraceContext + Baggage` propagation when no global propagator is configured, but it does **not** install OpenTelemetry SDK providers or exporters. To export spans and metrics, configure OpenTelemetry SDK `TracerProvider` and `MeterProvider` instances with exporters (globally via `otel.SetTracerProvider` / `otel.SetMeterProvider`, or as Rays Beams).

Customize via `rays.watermill.otel.withoutMetrics` / `withoutTraces` (set either to `true` to disable that signal).
