---
title: "AMQP / RabbitMQ"
weight: 5
---

# AMQP / RabbitMQ Driver

The **`amqp`** driver connects Rays Watermill to RabbitMQ and other AMQP 0-9-1 brokers via `github.com/ThreeDotsLabs/watermill-amqp/v3`.

## 📦 Installation & Import

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/drivers/amqp
```

Underscore-import it in `main.go`:

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/amqp"
)
```

## Exchange & Queue Topology

Both the publisher and **all** subscriber modes share the same **PubSub exchange topology** (using `exchangeType` — `"topic"` in the embedded `primary` YAML, or Watermill's `"fanout"` default if `exchangeType` is omitted on an explicitly declared named instance), ensuring a single publisher can simultaneously feed competing workers, multiple named consumer groups, and broadcast listeners:

| Mode | Watermill AMQP Topology | Queue Naming |
| :--- | :--- | :--- |
| **Publisher** | `NewDurablePubSubConfig(url, nil)` | Publishes to the topic's exchange |
| **`COMPETING` (default group)** | `NewDurablePubSubConfig` | Stable topic-derived queue (`GenerateQueueNameTopicName`) — replicas compete on the same durable queue |
| **`COMPETING` (named `ConsumerGroup`)** | `NewDurablePubSubConfig` | Suffixed durable queue (`GenerateQueueNameTopicNameWithSuffix(group)`) — each group gets its own durable queue bound to the exchange |
| **`BROADCAST`** | `NewDurablePubSubConfig` (`Queue.Durable = false`, `Queue.AutoDelete = true`) | Non-durable, auto-deleted suffixed queue (`GenerateQueueNameTopicNameWithSuffix(subscriberID)`) bound to the same durable exchange, receiving every message |

> **💧 Watermill Developer Note:** Unlike raw `watermill-amqp`'s `NewDurableQueueConfig` (which uses the default exchange directly and cannot coexist cleanly with PubSub exchanges), Rays Watermill uses `NewDurablePubSubConfig` for default competing queues too so default competing, named groups, and broadcast subscribers all bind to the exact same exchange.

## Programmatic Configuration (`AMQPConfigOverride`)

```go
package config

import (
    wmamqp "github.com/ThreeDotsLabs/watermill-amqp/v3/pkg/amqp"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/amqp"
)

type AMQPCustomizer struct {
    Component
}

func (c *AMQPCustomizer) AMQPConfigOverride(instance string, cfg *wmamqp.Config) {
    if instance == "primary" {
        cfg.Consume.Qos.PrefetchCount = 10
    }
}

var (
    _    AMQPConfigOverride = &AMQPCustomizer{}
    _, _                    = any(&AMQPCustomizer{}).(Stereotype)
)
```

## Client TLS Configuration (`AMQPTLSConfigProvider`)

```go
type AMQPTLS struct {
    Component
}

func (t *AMQPTLS) AMQPTLSConfig(instance string) *tls.Config {
    if instance == "primary" {
        return &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "rabbitmq.example.com"}
    }
    return nil
}

var (
    _    AMQPTLSConfigProvider = &AMQPTLS{}
    _, _                       = any(&AMQPTLS{}).(Stereotype)
)
```

## YAML Configuration

```yaml
rays:
  watermill:
    primary: amqp
    drivers:
      amqp:
        primary:
          url: "amqp://127.0.0.1:5672/"
          exchangeType: "topic"   # Embedded primary default is "topic"; omitting on a named instance leaves Watermill's "fanout" default (RabbitMQ rejects changing type on an existing exchange)
```
