---
title: "AWS SQS & SNS"
weight: 8
---

# AWS SQS & SNS Driver

The **`aws`** driver connects Rays Watermill to Amazon SQS and Amazon SNS (with SQS fan-out) via `github.com/ThreeDotsLabs/watermill-aws` and the AWS SDK for Go v2.

## 📦 Installation & Import

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/drivers/aws
```

Underscore-import it in `main.go`:

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/aws"
)
```

## Choosing `mode: sqs` vs `mode: sns`

| Mode | Best For | Delivery Semantics |
| :--- | :--- | :--- |
| **`sqs` (default)** | Simple point-to-point work queues | Supports default `COMPETING` delivery on a single SQS queue per topic. **Rejects `BROADCAST` and explicit `ConsumerGroup`** with `WatermillConfigError` (because a single SQS queue cannot deliver independent copies to multiple groups or broadcast subscribers). |
| **`sns`** | Multi-group Pub/Sub and `BROADCAST` fan-out | Publishes to an SNS topic and subscribes via SNS-backed SQS queues. Supports default `COMPETING`, multiple named `ConsumerGroup`s, and `BROADCAST` fan-out! |

### Deterministic Collision-Safe Queue Naming (`mode: sns`)

SQS queue names are strictly limited to **80 characters** (`[a-zA-Z0-9_-]`). In `mode: sns`, Rays Watermill generates deterministic queue names in the format `<sanitized-topic>-<sanitized-id>-<16-hex-sha256>` (truncated safely to ≤ 80 characters) using the full length-prefixed `(topicArn, kind, id)` tuple:

- **Default `COMPETING`:** `kind = "default"`, `id = instance`
- **Named `ConsumerGroup`:** `kind = "group"`, `id = opts.ConsumerGroup`
- **`BROADCAST`:** `kind = "broadcast"`, `id = opts.SubscriberID` (or generated UUID)

## Topic Resolution (`accountId`) & LocalStack (`endpoint`)

- **`accountId` (SNS mode):** When non-empty, builds `sns.NewGenerateArnTopicResolver(accountId, region)` so plain topic names like `"orders.created"` automatically resolve to full SNS Topic ARNs. When empty, uses `sns.TransparentTopicResolver{}` (expecting full Topic ARNs).
- **`endpoint`:** Sets `awsCfg.BaseEndpoint`, making local development against LocalStack or ElasticMQ a one-line YAML change.

## Programmatic Configuration (`AWSConfigOverride`)

Implement `AWSConfigOverride` to customize the base AWS SDK v2 config and any SQS/SNS publisher or subscriber config per instance:

```go
package config

import (
    "github.com/ThreeDotsLabs/watermill-aws/sns"
    "github.com/ThreeDotsLabs/watermill-aws/sqs"
    awsapi "github.com/aws/aws-sdk-go-v2/aws"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/aws"
)

type AWSCustomizer struct {
    Component
}

func (c *AWSCustomizer) AWSConfigOverride(instance string, cfg *awsapi.Config) {}
func (c *AWSCustomizer) AWSSQSPublisherOverride(instance string, cfg *sqs.PublisherConfig) {}
func (c *AWSCustomizer) AWSSQSSubscriberOverride(instance string, cfg *sqs.SubscriberConfig) {}
func (c *AWSCustomizer) AWSSNSPublisherOverride(instance string, cfg *sns.PublisherConfig) {}
func (c *AWSCustomizer) AWSSNSSubscriberOverride(instance string, cfg *sns.SubscriberConfig) {}

var (
    _    AWSConfigOverride = &AWSCustomizer{}
    _, _                   = any(&AWSCustomizer{}).(Stereotype)
)
```

## YAML Configuration

```yaml
rays:
  watermill:
    primary: aws
    drivers:
      aws:
        primary:
          region: "us-east-1"          # Defaults to "us-east-1"
          endpoint: ""                 # Optional custom endpoint (e.g. "http://localhost:4566" for LocalStack)
          mode: "sqs"                  # "sqs" (single competing queue) or "sns" (SNS+SQS fan-out & groups)
          accountId: ""                # Optional AWS account ID for SNS ARN generation
          doNotCreateIfMissing: false  # Optional: fail instead of auto-creating queues/topics
```
