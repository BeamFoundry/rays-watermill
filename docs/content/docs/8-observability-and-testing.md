---
title: "8. OpenTelemetry & Testing"
weight: 8
---

# OpenTelemetry & Testing

## OpenTelemetry Observability (`pkg/contrib/otel`)

The standalone `pkg/contrib/otel` sub-module adds automatic **W3C distributed trace propagation**, **producer & consumer spans**, and **OpenTelemetry metrics** to every publisher and subscriber managed by Rays Watermill — with zero changes to your handlers.

### 📦 Installation & Zero-Code Enablement

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/contrib/otel
```

Underscore-import the package in `main.go`:

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/contrib/otel"
)
```

That registers `OtelWatermillInstrument`, which implements both `WatermillPublisherDecorator` and `WatermillMiddleware`:

> **⚠️ Telemetry SDK Prerequisite:** Blank-importing `pkg/contrib/otel` installs the messaging instrumentation and automatically defaults to W3C `TraceContext` + `Baggage` header propagation, but it does **not** configure OpenTelemetry SDK providers or exporters. To collect and export spans or metrics, configure OpenTelemetry SDK `TracerProvider` and `MeterProvider` instances with your desired exporters (either globally via `otel.SetTracerProvider` / `otel.SetMeterProvider`, or by registering them as Rays Beams); otherwise OpenTelemetry's default no-op global providers drop recorded spans and metrics.

- **Providers via DI or Globals:** Optionally inject Rays Beams for `otelmetric.MeterProvider`, `oteltrace.TracerProvider`, and `propagation.TextMapPropagator`; any omitted provider automatically falls back to OpenTelemetry's global `otel.GetMeterProvider()` / `otel.GetTracerProvider()` / `otel.GetTextMapPropagator()`.
- **Automatic W3C Propagation Fallback:** If no DI or global `TextMapPropagator` is configured (or the global propagator is a no-op with zero fields), `OtelWatermillInstrument` automatically defaults to W3C `TraceContext` + `Baggage` so `traceparent` metadata propagates out of the box.
- **Per-Message Batch Propagation:** In `PublishBatch`, each message derives and injects trace context from its own `msg.Context()` rather than reusing the first message's context across the batch.
- **Panic Accounting:** Consume metrics and span error status run in a deferred cleanup hook, so panics inside handlers are recorded in `rays.messaging.consumed`, `rays.messaging.consume.errors`, `rays.messaging.consume.duration`, and on the consumer span before re-panicking to `Recoverer`.

### Emitted Spans & Metrics

| Signal | Name | Kind / Unit | Attributes |
| :--- | :--- | :--- | :--- |
| **Span** | `messaging.publish <topic>` | `PRODUCER` | `messaging.system="watermill"`, `messaging.destination.name=<topic>`, `messaging.broker=<driver>:<instance>` |
| **Span** | `messaging.process <topic>` | `CONSUMER` | `messaging.system="watermill"`, `messaging.destination.name=<topic>` |
| **Counter** | `rays.messaging.published` | `Int64Counter` | `messaging.system`, `messaging.destination.name`, `messaging.broker` |
| **Counter** | `rays.messaging.publish.errors` | `Int64Counter` | `messaging.system`, `messaging.destination.name`, `messaging.broker` |
| **Histogram** | `rays.messaging.publish.duration` | `Float64Histogram` (`s`) | `messaging.system`, `messaging.destination.name`, `messaging.broker` |
| **Counter** | `rays.messaging.consumed` | `Int64Counter` | `messaging.system`, `messaging.destination.name` |
| **Counter** | `rays.messaging.consume.errors` | `Int64Counter` | `messaging.system`, `messaging.destination.name` |
| **Histogram** | `rays.messaging.consume.duration` | `Float64Histogram` (`s`) | `messaging.system`, `messaging.destination.name` |

### YAML Configuration

Both metrics and traces are enabled by default (`withoutMetrics: false`, `withoutTraces: false`). Set either flag to `true` in `application.yaml` to disable that signal:

```yaml
rays:
  watermill:
    otel:
      withoutMetrics: false   # Set to true to disable rays.messaging.* metrics
      withoutTraces: true     # Example: disable producer/consumer spans while keeping metrics
```

For programmatic or unit-test construction outside the container, use `otel.NewOtelWatermillInstrument(mp, tp, prop, enableMetrics, enableTraces)`.

---

## Testing Your Messaging Code

Rays gives you two complementary testing levels depending on what you want to verify:

### 1. Fast, Deterministic Unit Tests with `messaging.FakePubSub`

When testing business services, `TopicRef[T]`, `MessageListener` methods, or `WithAfterCommit()` transactional flows, you do not even need Watermill running. Use `github.com/BeamFoundry/rays/pkg/messaging.NewFakePubSub()`:

- **Synchronous delivery:** `Publish` invokes matching subscribers deterministically before returning — no sleeps, no flakes.
- **Full delivery semantics:** Supports `COMPETING` round-robin groups, `BROADCAST` fan-out, named sub-brokers (`RegisterBroker`), and `WithAfterCommit()` (`SetTransactionManager`).
- **Built-in assertions & fault injection:** `Published(topic)`, `AllPublished()`, `AckCount()`, `NackCount()`, `SetPublishError(err)`, `SetSubscribeError(err)`, and `Reset()`.

```go
fake := messaging.NewFakePubSub()
defer fake.Reset()

// Wire directly via BindMessagingRefs or register in TestingContext with rays.watermill.enabled=false
err := messaging.BindMessagingRefs(orderSvc, &messaging.RefBindings{
    Provider:  fake,
    TxManager: txMgr,
})
Expect(err).NotTo(HaveOccurred())

Expect(orderSvc.CreateOrder(ctx, "ord-1", 4200)).To(Succeed())
Expect(fake.Published("orders.created")).To(HaveLen(1))
```

### 2. Full End-to-End Container Tests with Built-in `gochannel`

When you want to test the full Watermill router pipeline — including `Retry`, `Timeout`, `Recoverer`, `PoisonQueue`, custom `WatermillMiddleware`s, and OpenTelemetry instrumentation — boot Rays' `TestingContext` with the default `gochannel` driver:

```go
GetContainer().Reset()
GetContainer().EnableScanning()
_ = GetContainer().LoadConfigAt(map[string]any{
    "router": map[string]any{
        "middlewares": map[string]any{
            "timeout": "5s",
            "retry": map[string]any{
                "maxRetries":      2,
                "initialInterval": "10ms",
            },
            "poisonQueue": map[string]any{
                "topic": "orders.dlq",
            },
        },
    },
}, "rays.watermill")

Expect(GetContainer().Initialize()).NotTo(HaveOccurred())
defer func() { _ = GetContainer().Shutdown() }()
```

> **💡 Testing Tip:** Because `gochannel` delivers asynchronously through Watermill's router goroutines, assert side effects with Gomega's `Eventually(...)` (and always call `GetContainer().Shutdown()` in `DeferCleanup` / `AfterEach` to cleanly stop the router and drain handlers).
