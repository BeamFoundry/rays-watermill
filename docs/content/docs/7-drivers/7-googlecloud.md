---
title: "Google Cloud Pub/Sub"
weight: 7
---

# Google Cloud Pub/Sub Driver

The **`googlecloud`** driver connects Rays Watermill to Google Cloud Pub/Sub via `github.com/ThreeDotsLabs/watermill-googlecloud/v2`. Authentication uses standard Google Application Default Credentials (ADC) or custom gRPC client options via `GoogleCloudConfigOverride`.

## 📦 Installation & Import

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/drivers/googlecloud
```

Underscore-import it in `main.go`:

```go
import (
    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/googlecloud"
)
```

## Delivery Semantics & Subscription Naming

- **`COMPETING` (default group):** Uses Watermill Google Cloud Pub/Sub's default subscription name derived from the topic, so all replicas pull from the same subscription.
- **`COMPETING` (named `ConsumerGroup`):** Generates an unambiguous, collision-resistant subscription name encoding `(topic, "group", group)` as `<sanitized-topic>-<sanitized-group>-<16-hex-sha256>` capped at **255 characters** (Google Cloud Pub/Sub's limit).
- **`BROADCAST`:** Generates an unambiguous per-instance subscription name encoding `(topic, "broadcast", subscriberID)` capped at **255 characters**. Omit `WithSubscriberID` to receive a unique auto-generated UUID, or assign a **distinct** explicit `WithSubscriberID` to each independently receiving broadcast subscriber (two subscribers using the same explicit ID share one Pub/Sub subscription and split messages instead of broadcasting).

> **💡 Collision-Safe Naming:** Because topic and group names can contain punctuation (like `.` or `-`) that sanitize to `-`, the driver appends a deterministic 16-hex SHA-256 digest of the length-prefixed original `(topic, kind, id)` tuple so distinct pairs like `("a-b", "c")` and `("a", "b-c")` never collide.

## Programmatic Configuration (`GoogleCloudConfigOverride`)

```go
package config

import (
    wmgcp "github.com/ThreeDotsLabs/watermill-googlecloud/v2/pkg/googlecloud"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/googlecloud"
)

type GCPCustomizer struct {
    Component
}

func (c *GCPCustomizer) GoogleCloudPublisherOverride(instance string, cfg *wmgcp.PublisherConfig) {
    // Customize ClientOptions, Marshaler, or ConnectTimeout
}

func (c *GCPCustomizer) GoogleCloudSubscriberOverride(instance string, cfg *wmgcp.SubscriberConfig) {
    // Customize ClientOptions, Unmarshaler, or ReceiveSettings
}

var (
    _    GoogleCloudConfigOverride = &GCPCustomizer{}
    _, _                           = any(&GCPCustomizer{}).(Stereotype)
)
```

## YAML Configuration

```yaml
rays:
  watermill:
    primary: googlecloud
    drivers:
      googlecloud:
        primary:
          projectId: "my-gcp-project"
          topicProjectId: ""                     # Optional: separate GCP project hosting the topics
          doNotCreateTopicIfMissing: false       # Optional: fail instead of auto-creating missing topics
          doNotCreateSubscriptionIfMissing: false # Optional: fail instead of auto-creating missing subscriptions
```
