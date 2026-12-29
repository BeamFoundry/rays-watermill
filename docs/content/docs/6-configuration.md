---
title: "6. Configuration & Multi-Instance"
weight: 6
---

# Configuration & Multi-Instance

Rays Watermill binds all router, middleware, driver, and OpenTelemetry settings through Rays `ConfigurationProperties` under the `rays.watermill` YAML namespace.

## Default Embedded Configuration

When you underscore-import `github.com/BeamFoundry/rays-watermill`, its `internal/autoconfig` package automatically embeds and registers the following default `watermill.yaml`:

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

> **💡 Exact Case Parity:** Rays `ConfigurationProperties` binds YAML keys **case-sensitively** to unexported struct fields (`closeTimeout`, `correlationId`, `maxRetries`, `consumerGroup`, `projectId`, `withoutMetrics`, etc.). Always match the exact camelCase spelling shown above.

## Common Overrides in `application.yaml`

For router settings and the built-in `"primary"` driver instances, you only need to declare the keys you want to change — omitted keys retain their embedded defaults. When defining a **new named driver instance** directly in YAML (such as `drivers.kafka.orders` below), declare every field that instance needs (or call `ctx.CopyDefaultConfig` first, see [Multiple Broker Instances](#multiple-broker-instances)), because explicitly configured named instances do **not** inherit omitted fields from `primary`:

```yaml
rays:
  watermill:
    primary: kafka:orders
    router:
      closeTimeout: 45s
      middlewares:
        timeout: 15s
        retry:
          maxRetries: 3
          initialInterval: 200ms
          maxInterval: 5s
          multiplier: 2.0
        poisonQueue:
          topic: "dead-letter.events"
    drivers:
      kafka:
        orders:
          brokers:
            - "kafka-1.internal:9092"
            - "kafka-2.internal:9092"
          consumerGroup: "orders-service"
```

### Disabling Auto-Configuration

To disable `WatermillAutoConfiguration`, `WatermillRouterRunner`, and `WatermillLifecycleHook` (for example in a test profile where you inject `FakePubSub` instead):

```yaml
rays:
  watermill:
    enabled: false
```

### Tuning Watermill Log Levels

Watermill's router, built-in middlewares, and drivers log through `rays.ApplicationContext().LoggerForPackage("github.com/ThreeDotsLabs/watermill")` (`core.WatermillLoggerPackage`). By default, Watermill inherits your root `rays.logging.level`. To quiet Watermill's startup/routing `INFO` logs or enable `DEBUG`/`TRACE` message tracing independently of the rest of your application, set an override under `rays.logging.loggers`:

```yaml
rays:
  logging:
    level: INFO
    loggers:
      github.com/ThreeDotsLabs/watermill: WARN # or DEBUG / TRACE when debugging delivery
```

Prefix entries such as `github.com/ThreeDotsLabs/: WARN` also apply.

## Multiple Broker Instances

You can connect to multiple instances of the same driver (or mix different drivers in the same application — for example `redisstream:cache` for fast broadcast invalidation alongside `kafka:orders` for durable order streams).

### Option A: Define Named Instances Directly in YAML

Add a new instance key under `rays.watermill.drivers.<driver>.<instance>`:

```yaml
rays:
  watermill:
    primary: kafka:orders
    drivers:
      kafka:
        orders:
          brokers: ["kafka-orders:9092"]
          consumerGroup: "order-workers"
        analytics:
          brokers: ["kafka-analytics:9092"]
          consumerGroup: "analytics-ingest"
      redisstream:
        cache:
          host: "redis-cache.internal"
          port: 6379
```

### Option B: Duplicate the Default Config Tree in `main.go`

If you want a new instance to inherit all defaults from `primary` before applying YAML overrides (the same pattern used in `rays-fiber`), call `CopyDefaultConfig` before `ctx.Initialize()`:

```go
ctx := rays.ApplicationContext()
ctx.CopyDefaultConfig(
    "rays.watermill.drivers.redisstream.primary",
    "rays.watermill.drivers.redisstream.cache",
)
```

> **💡 Fallback vs Explicit Named Instances:**
> - If you reference an instance name that is **absent** from `rays.watermill.drivers.<driver>` (for example `redisstream:extra`), the driver falls back to its `"primary"` instance configuration (or driver defaults if `"primary"` is absent).
> - If you **explicitly declare** a named instance map under `rays.watermill.drivers.<driver>.<instance>` in YAML, that map is bound as a whole and does **not** inherit omitted keys from `"primary"` (for example, declaring a named `sql` instance with only `dsn` leaves `driver: ""` and `autoInitializeSchema: false`). Either declare all required fields on the named instance or call `ctx.CopyDefaultConfig(...)` before `ctx.Initialize()`.

### Targeting Named Instances in Code

- **`MessageListener`:** ``messaging.MessageListener `Topic:"cache.evict" Broker:"redisstream:cache" Broadcast:"true"` ``
- **`TopicRef[T]`:** ``messaging.TopicRef[EvictEvent] `@:"Topic{name=cache.evict,broker=redisstream:cache}"` ``
- **`PublisherRef` / `PubSubRef`:** ``messaging.PublisherRef `@:"Broker{kafka:analytics}"` ``
- **`MessagingProvider`:** `provider.Provide("kafka:analytics")`
- **`WatermillAccess`:** `wm.Publisher("kafka:analytics")`

## Lifecycle Management & Graceful Shutdown

1. **Startup (`ctx.Initialize()` + `ctx.Run()`):**
   - `WatermillAutoConfiguration` wires `WatermillMessagingProvider`, `PrimaryPubSub`, and `WatermillAccess`.
   - `MessageListener` methods subscribe after `InitializingTask`s succeed, which lazily starts the managed `RouterManager`.
   - `WatermillRouterRunner` (`Application` + `BeamRunner`) calls `RouterManager.Start(context.Background())` synchronously (ensuring startup succeeds even if no listeners were registered at boot) and blocks `ctx.Run()` via `RouterManager.Wait()` until shutdown.
2. **Shutdown (`SIGINT`/`SIGTERM` or `ctx.Shutdown()`):**
   - Rays first closes declarative `MessageListener` subscriptions and drains their in-flight callbacks.
   - `WatermillLifecycleHook` (`BeamPreDestroy`) invokes `provider.Close()`, which closes the Watermill router (honoring `rays.watermill.router.closeTimeout`) before canceling the router context, then closes every cached driver subscriber and publisher (deduplicating shared instances).

> **💧 Watermill Developer Note:** `RouterManager.Close()` intentionally calls `router.Close()` *before* canceling the parent `runCtx` so Watermill signals graceful shutdown to handlers before context cancellation propagates.
