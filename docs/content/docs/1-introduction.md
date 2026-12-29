---
title: "1. Introduction"
weight: 1
---

# Introduction & Architecture

Modern applications frequently need components to communicate asynchronously — sending an email after an order is placed, invalidating caches across replicas, or fanning out domain events to multiple microservices.

**Rays Watermill** wires the backend-agnostic messaging APIs defined in `github.com/BeamFoundry/rays/pkg/messaging` to [Watermill](https://watermill.io/) and manages the entire messaging lifecycle inside the Rays IoC container.

## Messaging in 60 Seconds (New to Pub/Sub?)

If you have never used a message broker or Watermill before, you only need five concepts to understand everything in this guide:

1. **Message (`*messaging.Message`):** An envelope carrying a unique `ID`, raw bytes (`Payload`), string key-value headers (`Metadata`), and a `context.Context`.
2. **Topic:** A named channel (such as `"orders.created"` or `"cache.invalidate"`). Publishers send messages to a topic; subscribers listen to that topic.
3. **Broker:** The transport engine moving messages from publishers to subscribers — for example, an in-memory channel for local development (`gochannel`), Redis Streams, NATS, Kafka, RabbitMQ (AMQP), SQL tables, Google Cloud Pub/Sub, or AWS SQS/SNS.
4. **Ack / Nack (Acknowledgment):** When your handler receives a message:
   - Returning **`nil`** tells the broker *"processed successfully — do not redeliver"* (**Ack**).
   - Returning an **error** tells the broker *"processing failed"* (**Nack**), allowing retries, redelivery, or routing to a dead-letter (poison) queue.
5. **Delivery Mode (`COMPETING` vs `BROADCAST`):**
   - **Competing (default):** Multiple replicas of a service share a *consumer group*. Each message is delivered to **one** worker in that group (work-queue / horizontal scaling).
   - **Broadcast:** Every active subscriber receives its own copy of **every** message (fan-out — ideal for cache invalidation or live configuration reloads).

## Why Rays Watermill?

Using a messaging library directly in a large Go service typically means hand-wiring broker clients, manually starting and stopping router goroutines on `SIGINT`, repeating middleware setup, and coupling business services to a specific broker SDK.

**Rays Watermill** solves this by treating messaging as first-class IoC components:

- **Backend-Agnostic Application Code:** Your services depend on `rays/pkg/messaging` (`PubSub`, `Publisher`, `Subscriber`, `TopicRef[T]`, `MessageListener`). You can develop and test in-process with `gochannel` (or `FakePubSub`) and deploy to Redis Streams, Kafka, NATS, AMQP, SQL, GCP Pub/Sub, or AWS SQS/SNS by changing configuration — not business logic.
- **Zero-Boilerplate Lifecycle:** An internal `BeamRunner` starts the message router during `ctx.Run()`, and a `PreDestroy` hook gracefully drains active handlers and closes broker connections on shutdown.
- **Modular Drivers:** Only the lightweight in-process `gochannel` driver is bundled in the root module. All external brokers and OpenTelemetry live in separate Go sub-modules so your binary never pulls unused cloud or broker SDKs.
- **Declarative Listeners & Refs:** Annotate methods with `MessageListener` or struct fields with `@:"Topic{...}"` / `@:"Broker{...}"` instead of writing manual subscription bootstrap code.
- **Escape Hatch When You Need It:** Inject `WatermillAccess` whenever you want direct access to the underlying `*message.Router`, native Watermill `Publisher`/`Subscriber`, or `watermill.LoggerAdapter`.

## Architecture Overview

```text
┌───────────────────────────────────────────────────────────────────────────┐
│                         Your Application Beams                            │
│  • Inject messaging.PubSub / Publisher / Subscriber / MessagingProvider   │
│  • Embed messaging.MessagingRefs (@:"Broker{...}", @:"Topic{...}")        │
│  • Declare MessageListener methods on singleton Stereotype Beams          │
│  • (Optional) Inject core.WatermillAccess for native Watermill APIs       │
└───────────────────────────────────┬───────────────────────────────────────┘
                                    │
                                    ▼
┌───────────────────────────────────────────────────────────────────────────┐
│                 WatermillMessagingProvider (pkg/router)                   │
│  • Resolves "<driver>:<instance>" targets ("default" → rays.watermill.primary)
│  • Applies WatermillPublisherDecorator & WatermillSubscriberDecorator     │
│  • Integrates rays TransactionManager for WithAfterCommit()               │
│  • Owns RouterManager (*message.Router + built-in & custom middlewares)   │
└───────────────┬───────────────────────────────────────────┬───────────────┘
                │                                           │
                ▼                                           ▼
┌───────────────────────────────┐         ┌─────────────────────────────────┐
│    RouterManager & Router     │         │   WatermillDriverEngine Beams   │
│  CorrelationID → PoisonQueue  │         │  • gochannel (built-in)         │
│  → Retry → Timeout →          │         │  • redisstream  • nats          │
│  Recoverer → Custom (OTel…)   │         │  • kafka        • amqp          │
│  • Managed by BeamRunner      │         │  • sql          • googlecloud   │
│  • Drained on PreDestroy      │         │  • aws                          │
└───────────────────────────────┘         └─────────────────────────────────┘
```

> **💧 Watermill Developer Note:** If you already use ThreeDotsLabs Watermill directly, here is how familiar Watermill pieces map into Rays Watermill:
>
> | Raw Watermill Concept | Rays Watermill Equivalent |
> | :--- | :--- |
> | `message.NewRouter` + `router.Run` / `router.Close` | Managed automatically by `RouterManager`, `WatermillRouterRunner` (`BeamRunner`), and `WatermillLifecycleHook` (`PreDestroy`) |
> | `router.AddConsumerHandler` | `MessageListener` method annotation, `Subscriber.Subscribe(...)`, or `WatermillAccess.Router()` |
> | `router.AddMiddleware(...)` | Built-in YAML middlewares (`rays.watermill.router.middlewares`) + custom `WatermillMiddleware` Beams |
> | `router.AddPublisherDecorators` / `AddSubscriberDecorators` | `WatermillPublisherDecorator` / `WatermillSubscriberDecorator` Beams (wraps drivers *before* backend subscription opens) |
> | `message.Message` (`UUID`, `Payload`, `Metadata`, `Context`) | `messaging.Message` (`ID`, `Payload`, `Metadata`, `Context`), converted via `ToWatermillMessage` / `FromWatermillMessage` |
> | `watermill.LoggerAdapter` | Automatically bridged to Rays `Logging` via `RaysLoggerAdapter` backed by `LoggerForPackage("github.com/ThreeDotsLabs/watermill")` |
> | Driver `NewPublisher` / `NewSubscriber` | Registered `WatermillDriverEngine` sub-modules configured under `rays.watermill.drivers.<driver>.<instance>` |
