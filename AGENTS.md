# AGENTS.md — BeamFoundry Rays Watermill Guide

This guide summarizes the architecture, conventions, APIs, configuration, and quality gates of **BeamFoundry Rays Watermill** (`github.com/BeamFoundry/rays-watermill`, Go 1.27+, built on `github.com/BeamFoundry/rays` and `github.com/ThreeDotsLabs/watermill`).

---

## 1. General Conventions

- **Dot Imports**: Application and internal code conventionally dot-import Rays and Rays Watermill core packages:
  ```go
  import (
      . "github.com/BeamFoundry/rays/pkg/core"
      . "github.com/BeamFoundry/rays/pkg/lang"
      . "github.com/BeamFoundry/rays-watermill/pkg/core"
  )
  ```
- **Stereotype Retention**: Keep Rays Beams reachable from dead-code elimination using:
  ```go
  var _, _ = any(&MyBean{}).(Stereotype)
  ```
- **Encapsulation**: Keep injected fields (`@:"Inject"`) and `ConfigurationProperties` fields unexported.
- **Error Handling**: Return structured Rays `Error` using `NewWatermillError` / `NewWatermillWrappedError` and the canonical error names (`WatermillErrorName`, `WatermillConfigErrorName`, `WatermillDriverErrorName`, `WatermillRouterErrorName`).

---

## 2. Repository & Multi-Module Layout

| Module / Package | Responsibility |
| :--- | :--- |
| `github.com/BeamFoundry/rays-watermill` (root) | Blank-import entrypoint (`rays_watermill.go`) registering `internal/autoconfig` and built-in `gochannel` |
| `internal/autoconfig` | Embedded default `config/watermill.yaml`, `rays.watermill` `ConfigurationProperties`, `MessagingProvider` / `Primary` `PubSub` / `WatermillAccess`, `WatermillRouterRunner` (`BeamRunner`), and `WatermillLifecycleHook` (`PreDestroy`) |
| `pkg/core` | `WatermillBroker` (derived from `messaging.Broker`), `WatermillDriverEngine`, `WatermillMiddleware`, `WatermillPublisherDecorator`, `WatermillSubscriberDecorator`, `WatermillAccess`, `RaysLoggerAdapter`, message conversion helpers |
| `pkg/router` | `RouterManager` (Watermill `*message.Router` + configurable built-in & custom middlewares + dynamic subscriptions) and `WatermillMessagingProvider` |
| `pkg/drivers/gochannel` *(in root module)* | Built-in default in-process driver (`Qualifier:"gochannel"`, `GoChannelConfigOverride`) |
| `pkg/drivers/redisstream` *(sub-module)* | `watermill-redisstream` (`Qualifier:"redisstream"`), `RedisStreamConfigOverride`, `RedisStreamTLSConfigProvider` |
| `pkg/drivers/nats` *(sub-module)* | `watermill-nats/v2` Core & JetStream (`Qualifier:"nats"`), `NatsConfigOverride`, `NatsTLSConfigProvider` |
| `pkg/drivers/kafka` *(sub-module)* | `watermill-kafka/v3` (`Qualifier:"kafka"`), `KafkaConfigOverride`, `KafkaTLSConfigProvider` |
| `pkg/drivers/amqp` *(sub-module)* | `watermill-amqp/v3` (`Qualifier:"amqp"`), `AMQPConfigOverride`, `AMQPTLSConfigProvider` |
| `pkg/drivers/sql` *(sub-module)* | `watermill-sql/v4` (`Qualifier:"sql"`), `SQLConfigOverride`, `SQLDBProvider` |
| `pkg/drivers/googlecloud` *(sub-module)* | `watermill-googlecloud/v2` (`Qualifier:"googlecloud"`), `GoogleCloudConfigOverride` |
| `pkg/drivers/aws` *(sub-module)* | `watermill-aws` SQS & SNS (`Qualifier:"aws"`), `AWSConfigOverride` |
| `pkg/contrib/otel` *(sub-module)* | `OtelWatermillInstrument` (W3C trace context propagation + producer/consumer spans + `rays.messaging.*` metrics) |

---

## 3. Quality Gates & Developer Commands

All changes **must** satisfy:
- **Exact 100.0% statement coverage** across root and all 8 sub-modules (`scripts/check-coverage.awk`).
- **0 `golangci-lint` issues** (`.golangci.yml`).
- **Clean `GOWORK=off` module & build checks** across all 9 Go modules.

```bash
make pre-commit       # go fix + golangci-lint fmt across all 9 modules
make tidy             # GOWORK=off go mod tidy across all 9 modules
make check            # vet, fmt-check, fix-check, mod-check (GOWORK=off), lint, test (100% coverage + -race)
make build-check      # standalone GOWORK=off cross-OS build across all 9 modules
```
