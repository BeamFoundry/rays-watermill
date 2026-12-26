---
title: "7. Messaging Drivers"
weight: 7
bookCollapseSection: true
---

# Messaging Drivers

Just like `rays-fiber`'s storage drivers, **Rays Watermill** keeps the root module lightweight by bundling only the in-process **`gochannel`** driver by default. All external messaging backends live in standalone Go sub-modules so your application binary only links the broker SDKs you actually use.

## Broker Naming Syntax (`<driver>:<instance>`)

Whenever you specify a broker in YAML (`rays.watermill.primary`), in a tag (`Broker:"redisstream:cache"` / `@:"Broker{kafka:orders}"`), or in code (`provider.Provide("amqp:primary")`), Rays Watermill parses `<driver>:<instance>`:

- `""` or `"default"` → resolves the value of `rays.watermill.primary` (default `"gochannel"`).
- `"<driver>"` (no colon) → defaults to instance `"primary"` (for example `"redisstream"` → `"redisstream:primary"`).
- `"<driver>:<instance>"` → selects a specific named configuration under `rays.watermill.drivers.<driver>.<instance>`.

## Importing External Drivers

1. Install the sub-module:
   ```bash
   go get github.com/BeamFoundry/rays-watermill/pkg/drivers/<driver>
   ```
2. Underscore-import it in `main.go` so its `WatermillDriverEngine` Beam registers itself under its `Qualifier`:
   ```go
   import (
       _ "github.com/BeamFoundry/rays-watermill"
       _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream"
   )
   ```
3. Configure it under `rays.watermill.drivers.<driver>.primary` (and optionally set `rays.watermill.primary: <driver>`).

## Driver Capability Matrix

| Driver | Module Path | Default `COMPETING` Group | `BROADCAST` Support | TLS Provider Beam | Config Override Beam | Special Notes |
| :--- | :--- | :--- | :---: | :--- | :--- | :--- |
| **[GoChannel](/rays-watermill/docs/7-drivers/1-gochannel/)** | Built-in (`root`) | `"default"` | Yes | N/A (in-process) | `GoChannelConfigOverride` | Ref-counted shared in-process broker; group-aware competing delivery + fan-out |
| **[Redis Streams](/rays-watermill/docs/7-drivers/2-redisstream/)** | `pkg/drivers/redisstream` | `"rays-<instance>"` | Yes (`ConsumerGroup: ""`) | `RedisStreamTLSConfigProvider` | `RedisStreamConfigOverride` | Standalone, Sentinel (`masterName`), and Cluster (`addrs`) via `go-redis/v9` |
| **[NATS](/rays-watermill/docs/7-drivers/3-nats/)** | `pkg/drivers/nats` | `"rays-<instance>"` | Yes (`QueueGroupPrefix: ""`, `SubscribersCount: 1`) | `NatsTLSConfigProvider` | `NatsConfigOverride` | Core NATS and JetStream (`jetStream: true`) |
| **[Kafka](/rays-watermill/docs/7-drivers/4-kafka/)** | `pkg/drivers/kafka` | `"rays-<instance>"` | Yes (`ConsumerGroup: ""`) | `KafkaTLSConfigProvider` | `KafkaConfigOverride` | Sarama-based; separate publisher/subscriber TLS base configs |
| **[AMQP / RabbitMQ](/rays-watermill/docs/7-drivers/5-amqp/)** | `pkg/drivers/amqp` | Durable topic queue | Yes (non-durable suffixed queue) | `AMQPTLSConfigProvider` | `AMQPConfigOverride` | PubSub exchange topology shared across publisher and all subscriber modes |
| **[SQL](/rays-watermill/docs/7-drivers/6-sql/)** | `pkg/drivers/sql` | Empty / configured group | Yes on `postgres` & `mysql`; **Rejected** on `*-queue` | Via `SQLDBProvider` / DSN | `SQLConfigOverride` | Optional `SQLDBProvider` to reuse `*sql.DB` (e.g., `rays-orm`); auto-closes owned pools |
| **[Google Cloud Pub/Sub](/rays-watermill/docs/7-drivers/7-googlecloud/)** | `pkg/drivers/googlecloud` | Topic-derived default | Yes (deterministic hashed sub ≤255 chars) | ADC / gRPC | `GoogleCloudConfigOverride` | Unambiguous sanitized + SHA-256 subscription naming |
| **[AWS SQS / SNS](/rays-watermill/docs/7-drivers/8-aws/)** | `pkg/drivers/aws` | SQS queue (`sqs`) or hashed queue (`sns`) | **Rejected** on `mode: sqs`; Yes on `mode: sns` | AWS SDK v2 | `AWSConfigOverride` | `mode: sqs` is single-queue competing only; use `mode: sns` for fan-out & groups |

## Available Drivers

Click any driver in the sidebar to view its installation command, delivery behavior, programmatic override and TLS interfaces, and YAML configuration.
