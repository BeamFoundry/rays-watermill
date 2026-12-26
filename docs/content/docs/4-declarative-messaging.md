---
title: "4. Declarative Messaging"
weight: 4
---

# Declarative Messaging

Rather than injecting `MessagingProvider` everywhere and writing imperative `Subscribe(...)` boilerplate in `PostConstruct`, Rays provides two declarative tools that work seamlessly with Rays Watermill:

1. **`MessageListener`** — turn any public method on a singleton Beam into a topic subscriber.
2. **`MessagingRefs`** — bind typed topics (`TopicRef[T]`) and broker handles (`PubSubRef`, `PublisherRef`, `SubscriberRef`) directly via struct tags.

---

## Declarative Listeners (`MessageListener`)

To subscribe to a topic declaratively, add an anonymous struct as the **first parameter** of a public method on any singleton `Stereotype` Beam (`Service`, `Component`, `Controller`, etc.) and embed `messaging.MessageListener` with struct tags:

```go
package billing

import (
    "context"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    "github.com/BeamFoundry/rays/pkg/messaging"
)

type OrderCreated struct {
    OrderID string `json:"orderId"`
    Amount  int    `json:"amount"`
}

type BillingListener struct {
    Service

    invoiceService *InvoiceService `@:"Inject"`
}

// Competing consumer in group "billing" on the default broker
func (l *BillingListener) HandleOrderCreated(
    _ struct {
        messaging.MessageListener `Topic:"orders.created" Group:"billing"`
    },
    ctx context.Context,
    event *OrderCreated,
) Error {
    return l.invoiceService.CreateInvoice(ctx, event.OrderID, event.Amount)
}

// Broadcast fan-out listener on a specific broker instance
func (l *BillingListener) OnConfigReloaded(
    _ struct {
        messaging.MessageListener `Topic:"config.reloaded" Broker:"redisstream:primary" Broadcast:"true"`
    },
    msg *messaging.Message,
) error {
    return l.invoiceService.ReloadPricing(msg.Payload)
}

var _, _ = any(&BillingListener{}).(Stereotype)
```

### Supported Struct Tags

All tag values support Rays `${config.path}` and `${config.path:default}` placeholder interpolation:

| Tag | Required | Default | Description |
| :--- | :---: | :--- | :--- |
| `Topic` | Yes | — | Topic name to subscribe to (e.g. `Topic:"orders.created"` or `Topic:"${app.topics.orders}"`). |
| `Broker` | No | `"default"` | Broker target passed to `MessagingProvider` (e.g. `"default"`, `"kafka:orders"`, `"redisstream:primary"`). |
| `Group` | No | driver default | Competing consumer group name. Mutually exclusive with `Broadcast:"true"`. |
| `Broadcast` | No | `"false"` | Set to `"true"` for fan-out delivery so every connected subscriber receives every message (requires a distributed driver for cross-process fan-out; `gochannel` is in-process only). |

### Supported Method Signatures

After the anonymous `MessageListener` first parameter, the method must accept one of four parameter patterns and return nothing, `error`, or `lang.Error`:

- `(ctx context.Context, msg *messaging.Message) [Error | error]` — raw message with context
- `(msg *messaging.Message) [Error | error]` — raw message only
- `(ctx context.Context, payload T) [Error | error]` — auto-unmarshaled value or pointer `T` with context
- `(payload T) [Error | error]` — auto-unmarshaled value or pointer `T` only

> **💡 Typed Decoding & Marshaler:** Typed listeners decode `msg.Payload` using the registered `messaging.Marshaler` Beam (defaulting to `messaging.JSONMarshaler`). Variadic methods are rejected during container initialization so reflection panics cannot happen at runtime.

### Startup Ordering & Graceful Teardown

Rays enforces strict startup and shutdown guarantees for `MessageListener` methods:

1. **Prepared before `InitializingTask`s, started after:** Listener metadata and signatures are validated early, but subscriptions are only opened **after** all enabled `InitializingTask`s (such as database migrations) have succeeded.
2. **Gated delivery during startup:** Messages arriving on an earlier subscription while later subscriptions are still registering are held behind a startup gate until all listeners succeed (or rejected cleanly on rollback if initialization fails).
3. **Graceful drain on shutdown:** `Container.Shutdown()` / `Reset()` stops all listener subscriptions and waits for in-flight callbacks to finish before destroying singleton Beams. Calling `Shutdown()` from inside a listener callback is safe and non-blocking.

---

## Declarative Refs (`MessagingRefs`)

Embed `messaging.MessagingRefs` (an `InnerBeamPostConstruct` inner beam) in any `Stereotype` struct to automatically bind broker and topic reference fields during initialization:

```go
package cache

import (
    "context"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    "github.com/BeamFoundry/rays/pkg/messaging"
)

type EvictEvent struct {
    Region string `json:"region"`
    Key    string `json:"key"`
}

type DistributedCacheSync struct {
    Component
    messaging.MessagingRefs

    // Typed topic handle with automatic transactional deferral
    evictions messaging.TopicRef[EvictEvent] `@:"Topic{name=cache.evict,broker=redisstream:primary,afterCommit=true}"`

    // Shorthand Topic tag (uses "default" broker, afterCommit=false)
    audit     messaging.TopicRef[string]     `@:"Topic{cache.audit}"`

    // Untyped broker handles
    events    messaging.PubSubRef            `@:"Broker{default}"`
    analytics messaging.PublisherRef         `@:"Broker{kafka:analytics}"`
    alerts    messaging.SubscriberRef        `@:"Broker{nats:primary}"`
}

func (c *DistributedCacheSync) NotifyEviction(ctx context.Context, region, key string) Error {
    // Automatically marshals EvictEvent to JSON, sets content-type,
    // and defers via TransactionManager.AfterCommit when a transaction is active!
    return c.evictions.Publish(ctx, EvictEvent{Region: region, Key: key})
}

var _, _ = any(&DistributedCacheSync{}).(Stereotype)
```

### Reference Types & Tag Syntax

| Field Type | Required Tag | Available Methods |
| :--- | :--- | :--- |
| `messaging.PubSubRef` | `@:"Broker{<name>}"` or `@:"Broker{name=<name>}"` | `PubSub()`, `Publisher()`, `Subscriber()`, `Publish(...)`, `Subscribe(...)` |
| `messaging.PublisherRef` | `@:"Broker{<name>}"` or `@:"Broker{name=<name>}"` | `Publisher()`, `Publish(...)`, `PublishBatch(...)` |
| `messaging.SubscriberRef` | `@:"Broker{<name>}"` or `@:"Broker{name=<name>}"` | `Subscriber()`, `Subscribe(...)` |
| `messaging.TopicRef[T]` | `@:"Topic{<topic>}"` or `@:"Topic{name=<topic>,broker=<broker>,afterCommit=true}"` | `Topic()`, `Publish(ctx, payload, opts...)`, `Subscribe(ctx, typedFn, opts...)` |

> **💡 Defaults:**
> - `@:"Broker"` or `@:"Broker{}"` defaults to `"default"` (`rays.watermill.primary`).
> - `@:"Topic"` or `@:"Topic{}"` defaults the topic name to the Go struct field name and the broker to `"default"`.
> - When wiring structs outside the Rays container (for example in unit tests), call `messaging.BindMessagingRefs(&myStruct, &messaging.RefBindings{...})` directly.

---

## Custom `WatermillBroker` Beam Attribute

`rays-watermill/pkg/core` defines `WatermillBroker`, a derived `BeamAttribute` extending `messaging.Broker` (mirroring how `rays-fiber` derives `FiberServer` from `Server`):

```go
import (
    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/core"
)

type AnalyticsMiddleware struct {
    Component
    WatermillBroker `Name:"analytics"`
}
```

When embedded on a Beam, `WatermillBrokerEvaluator` automatically populates two attributes:
- `"WatermillBroker"` → `"analytics"` (defaults to `"primary"` if `Name` is omitted)
- Parent `"Broker"` → `"rays.watermill.analytics"`

This allows filtering or grouping broker-scoped Beams with Rays' standard `@:"Inject,WatermillBroker{analytics}"` or `@:"Inject{GroupBy=Broker}"` tags.
