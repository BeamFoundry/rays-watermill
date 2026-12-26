---
title: "Kafka"
weight: 4
---

# Apache Kafka Driver

The **`kafka`** driver connects Rays Watermill to Apache Kafka via `github.com/ThreeDotsLabs/watermill-kafka/v3` (backed by IBM Sarama).

## 📦 Installation & Import

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/drivers/kafka
```

Underscore-import it in `main.go`:

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/kafka"
)
```

## Delivery Semantics

- **`COMPETING` (default):** Joins a Kafka consumer group so partitions are balanced across replicas. Priority:
  1. Explicit `WithConsumerGroup(...)` / `MessageListener` `Group:"..."`
  2. Configured YAML `consumerGroup`
  3. Automatic stable fallback `"rays-<instance>"` (e.g. `"rays-primary"`)
- **`BROADCAST`:** Sets `ConsumerGroup: ""`, instructing `watermill-kafka` to consume all partitions independently on each application instance (fan-out).

## Programmatic Configuration (`KafkaConfigOverride`)

Implement `KafkaConfigOverride` to tune Sarama settings, SASL authentication, custom marshalers, or partitioners per instance:

```go
package config

import (
    wmkafka "github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/kafka"
)

type KafkaCustomizer struct {
    Component
}

func (c *KafkaCustomizer) KafkaPublisherOverride(instance string, cfg *wmkafka.PublisherConfig) {
    if cfg.OverwriteSaramaConfig == nil {
        cfg.OverwriteSaramaConfig = wmkafka.DefaultSaramaSyncPublisherConfig()
    }
    cfg.OverwriteSaramaConfig.ClientID = "orders-api-pub"
}

func (c *KafkaCustomizer) KafkaSubscriberOverride(instance string, cfg *wmkafka.SubscriberConfig) {
    if cfg.OverwriteSaramaConfig == nil {
        cfg.OverwriteSaramaConfig = wmkafka.DefaultSaramaSubscriberConfig()
    }
    cfg.OverwriteSaramaConfig.ClientID = "orders-api-sub"
}

var (
    _    KafkaConfigOverride = &KafkaCustomizer{}
    _, _                     = any(&KafkaCustomizer{}).(Stereotype)
)
```

## Client TLS Configuration (`KafkaTLSConfigProvider`)

Implement `KafkaTLSConfigProvider` to enable TLS per instance. The driver starts from `wmkafka.DefaultSaramaSyncPublisherConfig()` for publishers and `wmkafka.DefaultSaramaSubscriberConfig()` for subscribers before enabling `Net.TLS`:

```go
type KafkaTLS struct {
    Component
}

func (t *KafkaTLS) KafkaTLSConfig(instance string) *tls.Config {
    if instance == "primary" {
        return &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "kafka.example.com"}
    }
    return nil
}

var (
    _    KafkaTLSConfigProvider = &KafkaTLS{}
    _, _                        = any(&KafkaTLS{}).(Stereotype)
)
```

## YAML Configuration

```yaml
rays:
  watermill:
    primary: kafka
    drivers:
      kafka:
        primary:
          brokers: ["127.0.0.1:9092"]   # Defaults to ["127.0.0.1:9092"] when empty
          consumerGroup: ""             # Default competing group (falls back to "rays-<instance>")
```
