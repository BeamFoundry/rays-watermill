---
title: "3. Publishing & Subscribing"
weight: 3
---

# Publishing & Subscribing

All application-facing messaging types live in `github.com/BeamFoundry/rays/pkg/messaging`. Because these interfaces are backend-agnostic, your code stays portable across brokers and trivial to unit-test.

## Core Interfaces

`WatermillAutoConfiguration` registers three core messaging Beams automatically (using `ConditionalOnMissingBeam` and `Primary`):

| Interface | What It Gives You |
| :--- | :--- |
| `messaging.PubSub` | Both `Publish`/`PublishBatch` and `Subscribe` on the configured `primary` broker (`"default"`). Also satisfies `messaging.Publisher` and `messaging.Subscriber` injections. |
| `messaging.MessagingProvider` | Resolves any named broker target (`Provide(name)`, `Publisher(name)`, `Subscriber(name)`) such as `"default"`, `"gochannel"`, `"redisstream:primary"`, or `"kafka:analytics"`. |
| `core.WatermillAccess` | Escape hatch for direct Watermill `*message.Router`, `message.Publisher`, `message.Subscriber`, and `watermill.LoggerAdapter` access (see [Chapter 5](/rays-watermill/docs/5-router-and-middlewares/)). |

### Injecting `PubSub` Directly

```go
type AuditService struct {
    Service

    pubsub messaging.PubSub `@:"Inject"`
}

func (s *AuditService) Record(ctx context.Context, payload []byte) Error {
    msg := messaging.NewMessage("", payload) // empty ID generates an RFC 4122 v4 UUID
    return s.pubsub.Publish(
        ctx,
        "audit.events",
        msg,
        messaging.WithMetadata("source", "audit-service"),
    )
}
```

### Resolving Multiple Brokers with `MessagingProvider`

Target strings follow the format `<driver>` (defaults to instance `"primary"`) or `<driver>:<instance>`:

- `""` or `"default"` → resolves the broker named in `rays.watermill.primary` (default `"gochannel"` → `"gochannel:primary"`).
- `"redisstream"` → resolves `"redisstream:primary"`.
- `"kafka:analytics"` → resolves the `"analytics"` instance of the `kafka` driver.

```go
type EventBridge struct {
    Service

    provider messaging.MessagingProvider `@:"Inject"`
}

func (b *EventBridge) Forward(ctx context.Context, msg *messaging.Message) Error {
    kafkaPub, err := b.provider.Publisher("kafka:analytics")
    if err != nil {
        return err
    }
    return kafkaPub.Publish(ctx, "analytics.raw", msg)
}
```

## Messages, Metadata & Typed Helpers

### `messaging.Message`

- `messaging.NewMessage(id, payload)` creates a message. Passing `id == ""` automatically generates a random UUID v4.
- `msg.Metadata` is a `map[string]string` (`Get`, `Set`, `Clone`).
- `msg.Copy()` deep-copies `Payload` and `Metadata` while preserving `ID` and `Context()`.
- Publish options attach headers without overwriting keys already set on `msg.Metadata`:
  - `messaging.WithMetadata(key, value)`
  - `messaging.WithMetadataMap(metadata)`

### Typed Publishing & Subscribing (`Marshaler`)

Instead of manually calling `json.Marshal` / `json.Unmarshal`, use the generic helpers:

- **`messaging.PublishTyped[T](ctx, pub, marshaler, topic, payload, opts...)`** — marshals `payload` (using `JSONMarshaler` when `marshaler == nil`), sets the `"content-type"` metadata header (`"application/json"` by default), and publishes the message.
- **`messaging.TypedHandler[T](marshaler, func(ctx context.Context, payload T) Error)`** — wraps a typed callback into a `messaging.HandlerFunc`.
- Pass `messaging.WithMarshaler(customMarshaler)` to override the marshaler per call, or register a custom `messaging.Marshaler` Beam so `TopicRef[T]` and `MessageListener` use it automatically.

```go
type CacheInvalidated struct {
    Region string `json:"region"`
    Key    string `json:"key"`
}

// Publish typed payload
err := messaging.PublishTyped(ctx, s.pubsub, nil, "cache.invalidate", CacheInvalidated{
    Region: "users",
    Key:    "user:42",
})

// Subscribe with typed handler
sub, err := s.pubsub.Subscribe(
    ctx,
    "cache.invalidate",
    messaging.TypedHandler(nil, func(ctx context.Context, ev CacheInvalidated) Error {
        return s.evictLocal(ev.Region, ev.Key)
    }),
    messaging.WithBroadcast(),
)
```

> **💧 Watermill Developer Note:** `messaging.Message` mirrors `watermill/message.Message` (`ID` ↔ `UUID`, `Payload`, `Metadata`, `Context`). Rays Watermill clones payloads and metadata at the boundary (`ToWatermillMessage` / `FromWatermillMessage`) so mutating a message after publish or inside a handler never races with the underlying broker. Watermill's final `wm.Ack()` or `wm.Nack()` is determined by the **final result after router middlewares complete**: returning `nil` acknowledges the message, while returning a non-nil `Error` flows through any configured middlewares first (so a transient error recovered by `Retry`, or dead-lettered by `PoisonQueue`, ends in `Ack`, whereas an unhandled error results in `Nack`).

## Delivery Modes (`COMPETING` vs `BROADCAST`)

Understanding delivery modes is essential when running more than one instance of your application.

> **💡 In-Process vs Distributed Drivers:** The built-in default **`gochannel`** driver is strictly **in-process** — separate application processes cannot see each other's messages or share consumer groups. For cross-replica competing consumers or cross-process broadcast (such as distributed cache invalidation), configure a shared distributed driver (`redisstream`, `nats`, `kafka`, `amqp`, `sql`, `googlecloud`, or `aws` in `sns` mode).

### 1. Competing Consumers (`COMPETING` — Default)

Think of competing consumers as a **team of cashiers working from a single line**. For each delivery, the consumer group routes the message to **one** worker replica rather than all replicas. If you deploy 5 replicas of `billing-service` in group `"billing"` on a distributed broker, each delivery goes to a single replica — not all 5. Delivery guarantees depend on the driver and its configuration: for example, Core NATS (`jetStream: false`) does not persist messages for redelivery if a subscriber process fails, whereas durable brokers and router `Retry` middleware can redeliver the same event. Whenever your driver or configuration can redeliver (including when `Retry` is enabled), design handlers to be **idempotent**.

- Omitting delivery options defaults to `DeliveryModeValues.COMPETING`.
- Use `messaging.WithConsumerGroup("billing")` to join a specific named group. Different groups (for example `"billing"` and `"analytics"`) each receive their own independent copy of every message, while replicas sharing the *same* group compete.
- If no consumer group is specified, drivers automatically assign a stable competing default (for example `"default"` in `gochannel`, `"rays-<instance>"` in `redisstream`/`nats`/`kafka`, or a durable topic queue in `amqp`).

### 2. Broadcast Fan-Out (`BROADCAST`)

Think of broadcast as a **PA loudspeaker announcement**. **Every** subscribing instance (within the process for `gochannel`, or across all connected replicas on a distributed broker) receives **every** message. This is the right mode for distributed cache invalidation, live feature-flag refreshes, or pushing updates to WebSocket gateways.

- Enable with `messaging.WithBroadcast()` (or `messaging.WithDeliveryMode(messaging.DeliveryModeValues.BROADCAST)`).
- Optionally pass `messaging.WithSubscriberID("<unique-instance-id>")` to give ephemeral broadcast subscriptions a deterministic identifier; otherwise Rays Watermill generates a unique UUID automatically. **Important:** every independently receiving broadcast subscriber must use a **distinct** `SubscriberID` (reusing the same explicit ID across two instances in drivers such as `sql`, `googlecloud`, `amqp`, or `aws` SNS causes them to share one queue/subscription and split messages instead of broadcasting; omit the option to keep auto-generated unique UUIDs).
- **Validation rule:** `WithBroadcast()` and `WithConsumerGroup(...)` are mutually exclusive — combining them fails immediately with `MessagingConfigError`.

> **⚠️ Driver Constraints:** Queue-only transports (`aws` in `mode: sqs`, and `sql` with `postgres-queue` or `mysql-queue`) cannot perform fan-out broadcast or multiple independent consumer groups. They fail fast with `WatermillConfigError` rather than silently misdelivering messages. See the [Driver Capability Matrix](/rays-watermill/docs/7-drivers/#driver-capability-matrix).

## Transactional Publishing (`WithAfterCommit`)

A classic distributed-systems bug is publishing an event *before* your database transaction commits: a consumer wakes up, queries the database for the new row, and gets "not found" — or worse, your transaction rolls back after the event was already sent!

Pass **`messaging.WithAfterCommit()`** to defer publishing until the active Rays `TransactionManager` commits:

```go
func (s *OrderService) PlaceOrder(ctx context.Context, order *Order) Error {
    return s.txManager.Transactional(func() Error {
        if err := s.repo.Save(order); err != nil {
            return err
        }
        // Deferred via txManager.AfterCommit:
        // • If Save or commit fails, this message is NEVER published.
        // • If commit succeeds, the message is published after the DB commit completes.
        return s.orderEvents.Publish(ctx, OrderCreated{OrderID: order.ID}, messaging.WithAfterCommit())
    })
}
```

- When **no transaction is active** (or no `TransactionManager` is wired), `WithAfterCommit()` publishes immediately so the same service method works both inside and outside transactions.
- Message payloads and option metadata are snapshotted at call time before deferral.

> **⚠️ Best-Effort Delivery Caveat:** `WithAfterCommit()` guarantees *ordering* (consumers only see committed state) and *rollback safety* (rolled-back transactions never publish), **not** two-phase atomic commit. If the broker is unreachable *after* the database has already committed, the publish error is logged by `DefaultTransactionManager` and cannot roll back the committed database transaction. For strict at-least-once delivery guarantees, use a transactional outbox pattern (for example with the `sql` driver or Watermill's SQL forwarder via `WatermillAccess`).

## Scoped Handle Lifecycle & Closing Subscriptions

Every call to `provider.Provide(name)` (and the auto-configured `PrimaryPubSub`) returns a scoped `*WatermillBrokerPubSub` handle:

- **`sub.Close()`** (on an individual `messaging.Subscription`): stops that single handler on the Watermill router and **waits for in-flight callbacks to finish** before returning. Calling `sub.Close()` from inside that subscription's own callback is deadlock-safe (it stops the handler without waiting on itself).
- **`handle.Close()`** (on a `PubSub` / `Subscriber` handle): stops **only** the subscriptions opened through *that specific handle* without closing unrelated consumers or shutting down the underlying shared broker connections. Any in-flight message arriving after `handle.Close()` is Nacked directly (not diverted to `PoisonQueue`).
- **`provider.Close()`**: automatically invoked during container `PreDestroy`; closes the router and every cached driver publisher and subscriber.

> **💧 Watermill Developer Note:** In raw Watermill, stopping the last handler on a `*message.Router` causes Watermill's `watchAllHandlersStopped` loop to close the entire router permanently. `RouterManager` registers an internal keepalive sentinel handler so stopping all user subscriptions never kills the router — later dynamic `Subscribe(...)` calls continue working seamlessly.
