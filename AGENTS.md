# AGENTS.md — BeamFoundry Rays Watermill Guide

This guide is a complete technical reference for AI agents both **integrating `rays-watermill` into downstream Rays applications** (Part 1) and **developing or maintaining `rays-watermill` itself** (Part 2).

Built for **Go 1.27+** on `github.com/BeamFoundry/rays` (`v0.6.0-rc.4+`, `pkg/messaging`) and `github.com/ThreeDotsLabs/watermill` (`v1.5.3+`).

---

# Part 1 — Application Consumer Guide (Reusing `rays-watermill`)

## 1. Bootstrap & Module Imports

Blank-import the root module in `main.go` to load the embedded `watermill.yaml`, wire `WatermillAutoConfiguration`, `WatermillRouterRunner`, and `WatermillLifecycleHook`, and register the built-in `gochannel` driver. External drivers and OpenTelemetry live in separate Go sub-modules and are also activated via blank import:

```go
import (
    "github.com/BeamFoundry/rays"

    // Required: auto-configures Watermill + built-in gochannel driver
    _ "github.com/BeamFoundry/rays-watermill"

    // Optional external broker drivers (install matching sub-module first):
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream"
    // _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/nats"
    // _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/kafka"
    // _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/amqp"
    // _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/sql"
    // _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/googlecloud"
    // _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/aws"

    // Optional OpenTelemetry tracing + metrics instrumentation:
    _ "github.com/BeamFoundry/rays-watermill/pkg/contrib/otel"
)
```

- **Auto-wired Singleton Beams** (all guarded by `ConditionalOnProperty Name:"rays.watermill.enabled" MatchIfMissing:"true"` and `ConditionalOnMissingBeam` + `Primary`):
  - `*router.WatermillMessagingProvider` (implements `messaging.MessagingProvider`; logs via `rays.ApplicationContext().LoggerForPackage(core.WatermillLoggerPackage)`, i.e. `"github.com/ThreeDotsLabs/watermill"`, tunable via `rays.logging.loggers`)
  - `messaging.PubSub` (`PrimaryPubSub`, bound to `"default"` → also satisfies `messaging.Publisher` and `messaging.Subscriber` injections)
  - `core.WatermillAccess` (native Watermill router/publisher/subscriber/logger access)
- **Disabling in tests/profiles**: Set `rays.watermill.enabled: false` to disable auto-configuration (for example when injecting `messaging.FakePubSub` instead).

---

## 2. Broker Target Syntax & Delivery Semantics

### Target Naming (`<driver>:<instance>`)

- `""` or `"default"` → resolves `rays.watermill.primary` (default `"gochannel"` → `"gochannel:primary"`).
- `"<driver>"` (no colon) → defaults instance to `"primary"`.
- `"<driver>:<instance>"` → selects `rays.watermill.drivers.<driver>.<instance>`. If `<instance>` is absent from YAML, drivers fall back to `"primary"` (or zero-value driver defaults). **Important:** if `<instance>` *is* explicitly declared in YAML, that map is bound as a whole and does **not** inherit omitted keys from `"primary"` — declare all required fields explicitly or call `CopyDefaultConfig` before `Initialize()`.
- **Multiple instances**: Add sibling YAML maps under `rays.watermill.drivers.<driver>.<instance>` (declaring all required fields) or call `ctx.CopyDefaultConfig("rays.watermill.drivers.<driver>.primary", "rays.watermill.drivers.<driver>.<instance>")` before `ctx.Initialize()`.

### Delivery Modes (`messaging.DeliveryMode`)

- **In-process vs distributed scope**: The default built-in `gochannel` driver is strictly **in-process** — cross-replica competing groups and cross-process broadcast require a shared distributed driver (`redisstream`, `nats`, `kafka`, `amqp`, `sql`, `googlecloud`, or `aws` in `sns` mode).
- **`COMPETING` (default)**: One worker per consumer group receives each delivery. Use `messaging.WithConsumerGroup("group")` (or `MessageListener` `Group:"group"`). Omitting the group uses each driver's stable competing default.
- **`BROADCAST`**: Every subscribing instance receives every message. Use `messaging.WithBroadcast()` (or `MessageListener` `Broadcast:"true"`). Optionally pass `messaging.WithSubscriberID("id")` for deterministic subscription names (must be **distinct** per independent broadcast recipient, or omit it to generate a unique UUID).
- **Invariant**: Combining `BROADCAST` with an explicit `ConsumerGroup` fails immediately with `MessagingConfigError`.

### Scoped Handle Lifecycle

- `provider.Provide(name)` returns a scoped `*router.WatermillBrokerPubSub` handle.
- `sub.Close()` on a `messaging.Subscription` (`*router.RouterSubscription`) stops that handler and waits for in-flight callbacks to drain (deadlock-safe when invoked from inside its own callback).
- `handle.Close()` on a `PubSub`/`Subscriber` handle stops **only** subscriptions opened through that handle without affecting other handles or closing driver connections; messages arriving after `handle.Close()` are Nacked directly (not diverted to `PoisonQueue`).
- `provider.Close()` is invoked automatically by `WatermillLifecycleHook.PreDestroy()`.

---

## 3. Publishing & Subscribing Patterns

### Pattern A — Declarative `MessageListener` Methods (Recommended for Consumers)

Embed `messaging.MessageListener` in an anonymous **first parameter** of any public method on a singleton `Stereotype` Beam:

```go
type OrderConsumer struct {
    Service
}

func (c *OrderConsumer) OnOrderCreated(
    _ struct {
        messaging.MessageListener `Topic:"orders.created" Broker:"default" Group:"billing"`
    },
    ctx context.Context,
    evt *OrderCreated,
) Error {
    return nil // nil = Ack; non-nil error/Error = Nack
}

var _, _ = any(&OrderConsumer{}).(Stereotype)
```

- **Tags** (support `${config.path}` / `${config.path:default}` interpolation):
  - `Topic` (required), `Broker` (default `"default"`), `Group` (optional), `Broadcast` (`"true"`/`"false"`, mutually exclusive with `Group`).
- **Allowed signatures** (return nothing, `error`, or `lang.Error`; variadic methods are rejected at `Initialize`):
  - `(ctx context.Context, msg *messaging.Message)` / `(msg *messaging.Message)`
  - `(ctx context.Context, payload T)` / `(payload T)` (decoded via `messaging.Marshaler`, defaulting to `JSONMarshaler`)
- **Lifecycle**: Validated during initialization; subscriptions open **after** all enabled `InitializingTask`s succeed, gated until every listener commits; drained before singleton teardown on `Shutdown()`/`Reset()`.

### Pattern B — Declarative `MessagingRefs` (Recommended for Publishers & Typed Topics)

Embed `messaging.MessagingRefs` (an `InnerBeamPostConstruct` inner beam) on any `Stereotype` Beam:

```go
type OrderService struct {
    Service
    messaging.MessagingRefs

    txManager   TransactionManager               `@:"Inject"`
    orderEvents messaging.TopicRef[OrderCreated] `@:"Topic{name=orders.created,broker=default,afterCommit=true}"`
    auditTopic  messaging.TopicRef[string]       `@:"Topic{orders.audit}"`
    rawBroker   messaging.PubSubRef              `@:"Broker{redisstream:primary}"`
    kafkaPub    messaging.PublisherRef           `@:"Broker{kafka:analytics}"`
    natsSub     messaging.SubscriberRef          `@:"Broker{nats:primary}"`
}
```

- `@:"Broker"` / `@:"Broker{}"` defaults to `"default"`.
- `@:"Topic"` / `@:"Topic{}"` defaults topic name to the struct field name and broker to `"default"`.
- `TopicRef[T].Publish(ctx, payload, opts...)` marshals with `messaging.Marshaler` (default JSON), sets `content-type`, and defers via `TransactionManager.AfterCommit` when `afterCommit=true` or `messaging.WithAfterCommit()` is passed.
- Outside the container (unit tests), wire refs with `messaging.BindMessagingRefs(&svc, &messaging.RefBindings{...})`.

### Pattern C — Direct Interface Injection

Inject `messaging.PubSub`, `messaging.Publisher`, `messaging.Subscriber`, or `messaging.MessagingProvider` directly with `@:"Inject"`. Use `messaging.PublishTyped[T](ctx, pub, marshaler, topic, payload, opts...)` and `messaging.TypedHandler[T](marshaler, fn)` for typed envelopes, and `messaging.WithMetadata` / `messaging.WithMetadataMap` / `messaging.WithMarshaler` / `messaging.WithAfterCommit` as options.

### Transactional Publishing (`WithAfterCommit`) Caveat

- Defers publishing via `TransactionManager.AfterCommit` when a Rays transaction is active on the current goroutine (publishes immediately if no transaction is active). Payloads and option metadata are snapshotted before deferral.
- **Best-effort**: Guarantees rollback safety and post-commit ordering, **not** atomic 2PC. A broker failure after commit is logged by `DefaultTransactionManager` and cannot roll back the committed transaction. Use a transactional outbox for guaranteed delivery.

---

## 4. Router, Middlewares, Decorators & `WatermillAccess`

### Built-in Router Middleware Chain (Outermost → Innermost)

1. `CorrelationID` (`rays.watermill.router.middlewares.correlationId`, default `true`)
2. `PoisonQueue` (`rays.watermill.router.middlewares.poisonQueue.topic`, default `""` = disabled) — uses `middleware.PoisonQueueWithFilter` excluding `context.Canceled`, publishes to `"default"` (`rays.watermill.primary`)
3. `Retry` (`rays.watermill.router.middlewares.retry.maxRetries > 0`, default `0` = disabled; `initialInterval: 100ms`, `maxInterval: 10s`, `multiplier: 2.0`)
4. `Timeout` (`rays.watermill.router.middlewares.timeout > 0`, default `0s` = disabled)
5. `Recoverer` (`rays.watermill.router.middlewares.recoverer`, default `true`) — inside `Retry` & `PoisonQueue` so panics become retryable/dead-letterable errors
6. Custom `core.WatermillMiddleware` Beams (including `OtelWatermillInstrument`)

### Extension Beams (`pkg/core`)

- `WatermillMiddleware`: `Middleware() message.HandlerMiddleware`
- `WatermillPublisherDecorator`: `DecoratePublisher(broker string, pub message.Publisher) (message.Publisher, Error)`
- `WatermillSubscriberDecorator`: `DecorateSubscriber(broker string, sub message.Subscriber) (message.Subscriber, Error)`
- `WatermillBroker`: derived `messaging.Broker` `BeamAttribute` (`Name:"<broker>"`, defaults to `"primary"` → writes `"WatermillBroker": "<broker>"` and parent `"Broker": "rays.watermill.<broker>"`).

### Critical Pitfalls to Avoid

1. **Never use `WatermillAccess.Router().AddSubscriberDecorators(...)` to intercept managed `PubSub`/`MessageListener` subscriptions.** `RouterManager` pre-subscribes on the driver before attaching the handler to Watermill's router so failed subscribes never leak orphaned handlers. Always register a `WatermillSubscriberDecorator` Beam instead.
2. **Do not rely on `WatermillAccess.Publisher(name).Close()` to close broker connections.** `WatermillAccess` returns scoped views: publisher view `Close()` is a no-op; subscriber view `Close()` cancels only subscriptions opened through that view (and forwards `SubscribeInitialize(topic)`). Central closure is owned by `WatermillMessagingProvider.Close()`.
3. **Router keepalive**: `RouterManager` registers an internal `rays.router.keepalive` sentinel handler so stopping all user subscriptions never triggers Watermill's `watchAllHandlersStopped` router shutdown.
4. **Multi-broker PoisonQueue**: `rays.watermill.router.middlewares.poisonQueue.topic` always publishes to the `"default"` (`primary`) broker. For per-broker DLQ isolation, leave it empty and register a custom `WatermillMiddleware`.

---

## 5. Configuration Schema & Per-Driver Details

All YAML keys bind **exact case-sensitively** to unexported `ConfigurationProperties` fields under `rays.watermill`:

| Driver (`Qualifier`) | YAML Keys (`rays.watermill.drivers.<driver>.<instance>`) | `COMPETING` Default | `BROADCAST` Behavior | Override / Provider Interfaces |
| :--- | :--- | :--- | :--- | :--- |
| `gochannel` *(built-in)* | `outputChannelBuffer` (`64`), `persistent` (`false`), `blockPublishUntilSubscriberAck` (`false`) | Group `"default"` (ref-counted shared channel + group dispatcher) | Fan-out to every broadcast subscriber | `GoChannelConfigOverride` (`GoChannelConfigOverride`) |
| `redisstream` | `host` (`127.0.0.1`), `port` (`6379`), `addrs`, `masterName`, `username`, `password`, `db` (`0`), `consumerGroup`, `maxLenApprox` (`0`), `oldestId`, `fanOutOldestId` | `"rays-<instance>"` if `consumerGroup` empty | `ConsumerGroup: ""`, `Consumer: opts.SubscriberID` | `RedisStreamConfigOverride` (`RedisStreamClientOverride`, `RedisStreamPublisherOverride`, `RedisStreamSubscriberOverride`), `RedisStreamTLSConfigProvider` (`RedisStreamTLSConfig`) |
| `nats` | `url` (`nats://127.0.0.1:4222`), `queueGroupPrefix`, `subscribersCount` (`1`), `ackWaitTimeout` (`30s`), `jetStream` (`false`), `autoProvision` (`false`), `durablePrefix` | `QueueGroupPrefix: "rays-<instance>"` if empty | Forces `QueueGroupPrefix: ""` **and** `SubscribersCount: 1` | `NatsConfigOverride` (`NatsPublisherOverride`, `NatsSubscriberOverride`), `NatsTLSConfigProvider` (`NatsTLSConfig`) |
| `kafka` | `brokers` (`["127.0.0.1:9092"]`), `consumerGroup` | `"rays-<instance>"` if `consumerGroup` empty | `ConsumerGroup: ""` (consumes all partitions) | `KafkaConfigOverride` (`KafkaPublisherOverride`, `KafkaSubscriberOverride`), `KafkaTLSConfigProvider` (`KafkaTLSConfig`; pub uses `DefaultSaramaSyncPublisherConfig`, sub uses `DefaultSaramaSubscriberConfig`) |
| `amqp` | `url` (`amqp://127.0.0.1:5672/`), `exchangeType` (`"topic"` on embedded `primary`; leaves Watermill's `"fanout"` default if omitted on a named instance) | `NewDurablePubSubConfig` + `GenerateQueueNameTopicName` (or `WithSuffix(group)`) | `NewDurablePubSubConfig` (`Exchange.Durable: true`, `Queue.Durable: false`, `Queue.AutoDelete: true`) + `WithSuffix(subscriberID)` | `AMQPConfigOverride` (`AMQPConfigOverride`), `AMQPTLSConfigProvider` (`AMQPTLSConfig`) |
| `sql` | `driver` (`"postgres"` on embedded `primary`), `dsn`, `schemaAdapter` (`"postgres"`/`"postgresql"`/`"postgres-queue"`/`"mysql"`/`"mysql-queue"`), `autoInitializeSchema` (`true` on embedded `primary`; false if omitted on a named instance), `pollInterval` (`1s`), `consumerGroup` | `group` on `postgres`/`mysql`; empty group only on `*-queue` | `"rays-broadcast-<id>"` on `postgres`/`mysql`; **REJECTS** `BROADCAST` and any named/configured group on `*-queue` with `WatermillConfigError` | `SQLConfigOverride` (`SQLPublisherOverride`, `SQLSubscriberOverride`), `SQLDBProvider` (`SQLDB(instance) (*sql.DB, Error)`). Owned `driver`/`dsn` pools auto-close on error & `Close()` and forward `SubscribeInitialize`; `SQLDBProvider` pools are NOT closed. |
| `googlecloud` | `projectId`, `topicProjectId`, `doNotCreateTopicIfMissing`, `doNotCreateSubscriptionIfMissing` | Watermill default topic subscription; named groups use `<sanitized>-<16-hex-sha256>` (≤255 chars) | `<sanitized-topic>-<sanitized-id>-<16-hex-sha256>` (≤255 chars) | `GoogleCloudConfigOverride` (`GoogleCloudPublisherOverride`, `GoogleCloudSubscriberOverride`) |
| `aws` | `region` (`"us-east-1"`), `endpoint`, `mode` (`"sqs"` or `"sns"`), `accountId`, `doNotCreateIfMissing` | `mode: sqs` single queue; `mode: sns` hashed queue ≤80 chars | **`mode: sqs` REJECTS `BROADCAST` and explicit `ConsumerGroup`** with `WatermillConfigError`; `mode: sns` supports both with hashed SQS queue names ≤80 chars | `AWSConfigOverride` (`AWSConfigOverride`, `AWSSQSPublisherOverride`, `AWSSQSSubscriberOverride`, `AWSSNSPublisherOverride`, `AWSSNSSubscriberOverride`) |

---

## 6. OpenTelemetry (`pkg/contrib/otel`) & Testing

### OpenTelemetry (`rays.watermill.otel`)

- Blank-importing `github.com/BeamFoundry/rays-watermill/pkg/contrib/otel` registers `OtelWatermillInstrument` (both `WatermillPublisherDecorator` and `WatermillMiddleware`).
- YAML keys: `rays.watermill.otel.withoutMetrics` (`false`), `rays.watermill.otel.withoutTraces` (`false`).
- Optionally injects Rays Beams for `otelmetric.MeterProvider`, `oteltrace.TracerProvider`, and `propagation.TextMapPropagator`; falls back to global OTel providers, and automatically defaults to W3C `TraceContext + Baggage` if no global propagator is configured (zero fields).
- **Spans**: `messaging.publish <topic>` (`PRODUCER`), `messaging.process <topic>` (`CONSUMER`).
- **Metrics**: `rays.messaging.published`, `rays.messaging.publish.errors`, `rays.messaging.publish.duration` (`s`), `rays.messaging.consumed`, `rays.messaging.consume.errors`, `rays.messaging.consume.duration` (`s`).
- Per-message trace context derivation across `PublishBatch`, and deferred panic accounting before re-panicking to `Recoverer`.

### Testing Downstream Applications

- **Unit tests (no broker, synchronous, deterministic)**: Use `github.com/BeamFoundry/rays/pkg/messaging.NewFakePubSub()` with `BindMessagingRefs` (or disable autoconfig via `rays.watermill.enabled: false` and register `FakePubSub` in `TestingContext`). Supports `Published`, `AllPublished`, `AckCount`, `NackCount`, `SetPublishError`, `SetSubscribeError`, `SetTransactionManager`, `RegisterBroker`, and `Reset`.
- **Integration tests (full Watermill router + middlewares)**: Boot `TestingContext` with the built-in `gochannel` driver, assert async outcomes with Gomega `Eventually(...)`, and always call `GetContainer().Shutdown()` on cleanup.

---

# Part 2 — Repository Contributor Guide

## 7. General Conventions

- **Dot Imports**: Application and internal code conventionally dot-import Rays and Rays Watermill core packages:
  ```go
  import (
      . "github.com/BeamFoundry/rays/pkg/core"
      . "github.com/BeamFoundry/rays/pkg/lang"
      . "github.com/BeamFoundry/rays-watermill/pkg/core"
  )
  ```
- **Stereotype Retention**: Keep Rays Beams reachable from dead-code elimination using:
  ```go
  var _, _ = any(&MyBean{}).(Stereotype)
  ```
- **Encapsulation**: Keep injected fields (`@:"Inject"`) and `ConfigurationProperties` fields unexported.
- **Error Handling**: Return structured Rays `Error` using `NewWatermillError` / `NewWatermillWrappedError` and the canonical error names:
  - `WatermillErrorName` (`"WatermillError"`)
  - `WatermillConfigErrorName` (`"WatermillConfigError"`)
  - `WatermillDriverErrorName` (`"WatermillDriverError"`)
  - `WatermillRouterErrorName` (`"WatermillRouterError"`)

---

## 8. Repository & Multi-Module Layout

| Module / Package | Responsibility |
| :--- | :--- |
| `github.com/BeamFoundry/rays-watermill` (root) | Blank-import entrypoint (`rays_watermill.go`) registering `internal/autoconfig` and built-in `gochannel` |
| `internal/autoconfig` | Embedded default `config/watermill.yaml`, `rays.watermill` `ConfigurationProperties`, `MessagingProvider` / `Primary` `PubSub` / `WatermillAccess`, `WatermillRouterRunner` (`BeamRunner`), and `WatermillLifecycleHook` (`PreDestroy`) |
| `pkg/core` | `WatermillBroker` (derived from `messaging.Broker`), `WatermillDriverEngine`, `WatermillMiddleware`, `WatermillPublisherDecorator`, `WatermillSubscriberDecorator`, `WatermillAccess`, `WatermillLoggerPackage` & `RaysLoggerAdapter`, `ToWatermillMessage` / `FromWatermillMessage`, canonical Watermill errors |
| `pkg/router` | `RouterManager` (Watermill `*message.Router` + keepalive sentinel + configurable built-in & custom middlewares + dynamic subscriptions), `RouterSubscription`, `WatermillMessagingProvider`, `WatermillBrokerPubSub` |
| `pkg/drivers/gochannel` *(in root module)* | Built-in default in-process driver (`Qualifier:"gochannel"`, `GoChannelConfigOverride`, ref-counted shared channel + competing group dispatcher) |
| `pkg/drivers/redisstream` *(sub-module)* | `watermill-redisstream` (`Qualifier:"redisstream"`), `RedisStreamConfigOverride`, `RedisStreamTLSConfigProvider` |
| `pkg/drivers/nats` *(sub-module)* | `watermill-nats/v2` Core & JetStream (`Qualifier:"nats"`), `NatsConfigOverride`, `NatsTLSConfigProvider` |
| `pkg/drivers/kafka` *(sub-module)* | `watermill-kafka/v3` (`Qualifier:"kafka"`), `KafkaConfigOverride`, `KafkaTLSConfigProvider` |
| `pkg/drivers/amqp` *(sub-module)* | `watermill-amqp/v3` (`Qualifier:"amqp"`), `AMQPConfigOverride`, `AMQPTLSConfigProvider` |
| `pkg/drivers/sql` *(sub-module)* | `watermill-sql/v4` (`Qualifier:"sql"`), `SQLConfigOverride`, `SQLDBProvider` |
| `pkg/drivers/googlecloud` *(sub-module)* | `watermill-googlecloud/v2` (`Qualifier:"googlecloud"`), `GoogleCloudConfigOverride` |
| `pkg/drivers/aws` *(sub-module)* | `watermill-aws` SQS & SNS (`Qualifier:"aws"`), `AWSConfigOverride` |
| `pkg/contrib/otel` *(sub-module)* | `OtelWatermillInstrument` (W3C trace context propagation + producer/consumer spans + `rays.messaging.*` metrics) |
| `docs/` *(Hugo module)* | Hugo Book documentation site (`hugo.toml`, `go.mod`, `content/docs/...`) deployed to GitHub Pages via `.github/workflows/hugo.yml` |

---

## 9. Quality Gates & Developer Commands

All changes **must** satisfy:
- **Exact 100.0% statement coverage** across root and all 8 Go sub-modules (`scripts/check-coverage.awk`).
- **0 `golangci-lint` issues** (`.golangci.yml`).
- **Clean `GOWORK=off` module & build checks** across all 9 Go modules.
- **Clean Hugo build** (`cd docs && hugo --minify`) whenever documentation under `docs/` changes.

```bash
make pre-commit       # go fix + golangci-lint fmt across all 9 modules
make tidy             # GOWORK=off go mod tidy across all 9 modules
make check            # vet, fmt-check, fix-check, mod-check (GOWORK=off), lint, test (100% coverage + -race)
make build-check      # standalone GOWORK=off cross-OS build across all 9 modules
make clean            # remove generated coverage artifacts
(cd docs && hugo --minify) # verify Hugo documentation site builds cleanly
```
