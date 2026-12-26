---
title: "2. Quickstart & Setup"
weight: 2
---

# Quickstart & Setup

Getting started with **Rays Watermill** requires zero external infrastructure. The root module ships with the built-in in-process **`gochannel`** driver enabled as the default primary broker, so you can publish and consume messages right away.

## 📦 Installation

```bash
go get github.com/BeamFoundry/rays-watermill
```

## 1. Define a Domain Event & Listener

Create a service that listens to the `"orders.created"` topic using a declarative `MessageListener` method. Rays automatically deserializes the JSON payload into your Go struct before calling your method.

```go
package orders

import (
    "context"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    "github.com/BeamFoundry/rays/pkg/messaging"
)

type OrderCreated struct {
    OrderID string `json:"orderId"`
    Total   int    `json:"total"`
}

type OrderNotifications struct {
    Service

    logger Logging `@:"Inject"`
}

func (n *OrderNotifications) OnOrderCreated(
    _ struct {
        messaging.MessageListener `Topic:"orders.created" Group:"notifications"`
    },
    ctx context.Context,
    event OrderCreated,
) Error {
    n.logger.InfoContext(ctx, "Order received", "orderId", event.OrderID, "total", event.Total)
    return nil // Returning nil acknowledges (Ack) the message
}

var _, _ = any(&OrderNotifications{}).(Stereotype)
```

## 2. Publish Typed Messages

Embed `messaging.MessagingRefs` in any Beam and declare a typed `messaging.TopicRef[OrderCreated]` field with `@:"Topic{orders.created}"`:

```go
package orders

import (
    "context"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    "github.com/BeamFoundry/rays/pkg/messaging"
)

type OrderService struct {
    Service
    messaging.MessagingRefs

    orderEvents messaging.TopicRef[OrderCreated] `@:"Topic{orders.created}"`
}

func (s *OrderService) CreateOrder(ctx context.Context, orderID string, total int) Error {
    return s.orderEvents.Publish(ctx, OrderCreated{
        OrderID: orderID,
        Total:   total,
    })
}

var _, _ = any(&OrderService{}).(Stereotype)
```

## 3. Bootstrap `main.go`

Underscore-import `github.com/BeamFoundry/rays-watermill` in your `main.go`. This loads the default embedded `watermill.yaml`, registers the built-in `gochannel` driver, wires `MessagingProvider` / `PubSub` / `WatermillAccess`, and attaches the router lifecycle hooks.

```go
package main

import (
    "os"

    "github.com/BeamFoundry/rays"

    // Auto-configures Watermill, the managed Router, and the built-in gochannel driver
    _ "github.com/BeamFoundry/rays-watermill"

    // Register your application packages so their Stereotypes are scanned
    _ "myrepo/myapp/pkg/orders"
)

func main() {
    ctx := rays.ApplicationContext()

    if err := ctx.Initialize(); err != nil {
        err.LogErrorWithStackTrace()
        os.Exit(1)
    }

    // Starts the managed Watermill router and blocks until SIGINT/SIGTERM,
    // then gracefully drains active handlers and closes broker connections.
    ctx.Run()
}
```

## 4. Switching to an External Broker Later

When you are ready to move from in-process `gochannel` to a distributed broker such as Redis Streams, Kafka, NATS, or RabbitMQ, your `OrderService` and `OrderNotifications` code **does not change at all**:

1. Install and underscore-import the driver sub-module in `main.go`:
   ```bash
   go get github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream
   ```
   ```go
   import (
       _ "github.com/BeamFoundry/rays-watermill"
       _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream"
   )
   ```
2. Point `rays.watermill.primary` to it in `application.yaml`:
   ```yaml
   rays:
     watermill:
       primary: redisstream
       drivers:
         redisstream:
           primary:
             host: 127.0.0.1
             port: 6379
   ```

> **💧 Watermill Developer Note:** You do not need to call `router.Run(ctx)`, `router.RunHandlers(ctx)`, or `router.Close()` manually. `WatermillAutoConfiguration` registers `WatermillRouterRunner` (a `BeamRunner` that starts the router synchronously before waiting) and `WatermillLifecycleHook` (a `PreDestroy` hook that closes the router and all cached driver publishers/subscribers cleanly).
