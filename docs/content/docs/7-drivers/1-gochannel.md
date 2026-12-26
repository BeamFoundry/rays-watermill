---
title: "GoChannel (Built-in)"
weight: 1
---

# GoChannel Driver (Built-in)

The **`gochannel`** driver is built directly into the root `github.com/BeamFoundry/rays-watermill` module and is configured as the default `primary` broker. It routes messages in-memory using Go channels — zero external services required — making it ideal for local development, modular monoliths, and integration tests.

## 📦 Installation & Import

Included automatically when you underscore-import the root module:

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
)
```

## Delivery Semantics & Shared Instance Lifecycle

- **Competing Consumers (`COMPETING`):** Subscribers sharing the same `ConsumerGroup` (or omitting `WithConsumerGroup`, which defaults to `"default"`) compete for messages on a topic — only **one** worker in the group receives each message. Different groups on the same topic each receive independent copies.
- **Broadcast (`BROADCAST`):** Every broadcast subscriber receives its own copy of every message published to the topic.
- **Reference-Counted Shared Channel:** All publishers and subscribers targeting the same instance (e.g. `gochannel:primary`) share a single reference-counted underlying `*gochannel.GoChannel`. Closing one handle only closes the underlying channel once the last live handle releases it, and removes closed instances from the cache so later lookups start fresh.
- **Worker Context & Ack/Nack Propagation:** Forwarded competing messages inherit the receiving worker's context cancellation and deadline while preserving original context values as fallback.

> **💧 Watermill Developer Note:** Raw Watermill's `gochannel.GoChannel` always fans out every message to every subscriber regardless of consumer groups. Rays Watermill wraps `gochannel.GoChannel` with a group-aware dispatcher so `COMPETING` vs `BROADCAST` behaves identically in-process and in production brokers like Kafka or Redis Streams.

## Programmatic Configuration (`GoChannelConfigOverride`)

Implement `GoChannelConfigOverride` on a Rays `Component` to customize `gochannel.Config` before an instance is created:

```go
package config

import (
    "github.com/ThreeDotsLabs/watermill/pubsub/gochannel"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/gochannel"
)

type GoChannelCustomizer struct {
    Component
}

func (c *GoChannelCustomizer) GoChannelConfigOverride(instance string, cfg *gochannel.Config) {
    if instance == "primary" {
        cfg.OutputChannelBuffer = 256
        cfg.BlockPublishUntilSubscriberAck = true
    }
}

var (
    _    GoChannelConfigOverride = &GoChannelCustomizer{}
    _, _                         = any(&GoChannelCustomizer{}).(Stereotype)
)
```

## Default YAML Configuration

```yaml
rays:
  watermill:
    primary: gochannel
    drivers:
      gochannel:
        primary:
          outputChannelBuffer: 64            # Channel buffer size (defaults to 64 if <= 0)
          persistent: false                  # Retain messages in memory for late subscribers
          blockPublishUntilSubscriberAck: false # Wait for subscriber Ack before Publish returns
```
