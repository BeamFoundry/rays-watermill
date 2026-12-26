---
title: "NATS"
weight: 3
---

# NATS Driver (Core & JetStream)

The **`nats`** driver connects Rays Watermill to [NATS](https://nats.io/) (both Core NATS and NATS JetStream) via `github.com/ThreeDotsLabs/watermill-nats/v2`.

## 📦 Installation & Import

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/drivers/nats
```

Underscore-import it in `main.go`:

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/nats"
)
```

## Delivery Semantics

- **`COMPETING` (default):** Uses NATS Queue Groups (`QueueGroupPrefix`). Priority:
  1. Explicit `WithConsumerGroup(...)` / `MessageListener` `Group:"..."`
  2. Configured YAML `queueGroupPrefix`
  3. Automatic stable fallback `"rays-<instance>"` (e.g. `"rays-primary"`)
  - Uses configured `subscribersCount` (defaults to `1` if `<= 0`) to scale concurrent queue-group workers.
- **`BROADCAST`:** Forces `QueueGroupPrefix: ""` **and** `SubscribersCount: 1` so a single logical broadcast subscriber receives every message exactly once rather than receiving duplicate copies per internal worker.

> **💧 Watermill Developer Note:** In `watermill-nats/v2`, setting `SubscribersCount > 1` with an empty `QueueGroupPrefix` opens multiple independent ungrouped subscriptions feeding the same handler, duplicating every broadcast message. Rays Watermill prevents this automatically in `BROADCAST` mode while preserving `subscribersCount` for `COMPETING` mode.

## Programmatic Configuration (`NatsConfigOverride`)

```go
package config

import (
    wmnats "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
    natsgo "github.com/nats-io/nats.go"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/nats"
)

type NatsCustomizer struct {
    Component
}

func (c *NatsCustomizer) NatsPublisherOverride(instance string, cfg *wmnats.PublisherConfig) {
    cfg.NatsOptions = append(cfg.NatsOptions, natsgo.Name("orders-publisher"))
}

func (c *NatsCustomizer) NatsSubscriberOverride(instance string, cfg *wmnats.SubscriberConfig) {
    cfg.NatsOptions = append(cfg.NatsOptions, natsgo.Name("orders-subscriber"))
}

var (
    _    NatsConfigOverride = &NatsCustomizer{}
    _, _                    = any(&NatsCustomizer{}).(Stereotype)
)
```

## Client TLS Configuration (`NatsTLSConfigProvider`)

Implement `NatsTLSConfigProvider` to attach `natsgo.Secure(tlsCfg)` per instance:

```go
type NatsTLS struct {
    Component
}

func (t *NatsTLS) NatsTLSConfig(instance string) *tls.Config {
    if instance == "primary" {
        return &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "nats.example.com"}
    }
    return nil
}

var (
    _    NatsTLSConfigProvider = &NatsTLS{}
    _, _                       = any(&NatsTLS{}).(Stereotype)
)
```

## YAML Configuration

```yaml
rays:
  watermill:
    primary: nats
    drivers:
      nats:
        primary:
          url: "nats://127.0.0.1:4222"
          queueGroupPrefix: ""     # Default competing queue group prefix (falls back to "rays-<instance>")
          subscribersCount: 1      # Worker count in COMPETING mode (forced to 1 in BROADCAST mode)
          ackWaitTimeout: 30s      # Ack wait timeout (defaults to 30s if <= 0)
          jetStream: false         # Set true to enable NATS JetStream (sets JetStreamConfig.Disabled = false)
          autoProvision: false     # Optional: auto-provision JetStream streams
          durablePrefix: ""        # Optional: JetStream durable consumer prefix
```
