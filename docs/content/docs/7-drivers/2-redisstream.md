---
title: "Redis Streams"
weight: 2
---

# Redis Streams Driver

The **`redisstream`** driver connects Rays Watermill to Redis Streams via `github.com/ThreeDotsLabs/watermill-redisstream` and `github.com/redis/go-redis/v9` (`UniversalClient`), supporting standalone Redis, Redis Sentinel, and Redis Cluster.

## 📦 Installation & Import

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream
```

Underscore-import it in `main.go`:

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream"
)
```

## Delivery Semantics

- **`COMPETING` (default):** Uses Redis Streams consumer groups (`XREADGROUP`). Group selection priority:
  1. Explicit `WithConsumerGroup(...)` / `MessageListener` `Group:"..."`
  2. Configured YAML `consumerGroup`
  3. Automatic stable fallback `"rays-<instance>"` (e.g. `"rays-primary"`)
- **`BROADCAST`:** Sets `ConsumerGroup: ""`, activating Watermill Redis Streams fan-out mode so every subscriber reads every message independently. `WithSubscriberID(...)` maps to `SubscriberConfig.Consumer`.

## Programmatic Configuration (`RedisStreamConfigOverride`)

Implement `RedisStreamConfigOverride` to customize the `go-redis` client options, publisher config, and subscriber config per instance:

```go
package config

import (
    "time"

    "github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
    goredis "github.com/redis/go-redis/v9"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream"
)

type RedisStreamCustomizer struct {
    Component
}

func (c *RedisStreamCustomizer) RedisStreamClientOverride(instance string, opts *goredis.UniversalOptions) {
    if instance == "primary" {
        opts.DialTimeout = 5 * time.Second
    }
}

func (c *RedisStreamCustomizer) RedisStreamPublisherOverride(instance string, cfg *redisstream.PublisherConfig) {
    // Customize publisher marshaler or maxlen
}

func (c *RedisStreamCustomizer) RedisStreamSubscriberOverride(instance string, cfg *redisstream.SubscriberConfig) {
    cfg.BlockTime = 200 * time.Millisecond
}

var (
    _    RedisStreamConfigOverride = &RedisStreamCustomizer{}
    _, _                           = any(&RedisStreamCustomizer{}).(Stereotype)
)
```

## Client TLS Configuration (`RedisStreamTLSConfigProvider`)

Implement `RedisStreamTLSConfigProvider` to supply a `*tls.Config` per instance (return `nil` to leave TLS disabled for that instance):

```go
type RedisTLS struct {
    Component
}

func (t *RedisTLS) RedisStreamTLSConfig(instance string) *tls.Config {
    if instance == "primary" {
        return &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "redis.example.com"}
    }
    return nil
}

var (
    _    RedisStreamTLSConfigProvider = &RedisTLS{}
    _, _                              = any(&RedisTLS{}).(Stereotype)
)
```

> **💡 Override Order:** `RedisStreamTLSConfig` is applied to `UniversalOptions.TLSConfig` *before* `RedisStreamClientOverride`, so your override can inspect or adjust the TLS config if needed.

## YAML Configuration

```yaml
rays:
  watermill:
    primary: redisstream
    drivers:
      redisstream:
        primary:
          host: 127.0.0.1        # Used when addrs is empty
          port: 6379             # Used when addrs is empty (defaults to 6379)
          addrs: []              # Explicit host:port list (enables Cluster or Sentinel with masterName)
          masterName: ""         # Sentinel master name (optional)
          username: ""
          password: ""
          db: 0
          consumerGroup: ""      # Default competing consumer group (falls back to "rays-<instance>")
          maxLenApprox: 0        # Approximate stream trim length (XADD MAXLEN ~); 0 = unbounded
          oldestId: ""           # Optional Redis Streams OldestId (e.g. "0" or "$")
          fanOutOldestId: ""     # Optional FanOutOldestId for BROADCAST mode
```
