---
title: "SQL (PostgreSQL / MySQL)"
weight: 6
---

# SQL Driver (PostgreSQL & MySQL)

The **`sql`** driver stores and polls messages directly inside PostgreSQL or MySQL tables via `github.com/ThreeDotsLabs/watermill-sql/v4`. It is ideal when you want durable messaging without running a separate broker, or when building transactional outbox workflows alongside your database.

## 📦 Installation & Import

```bash
go get github.com/BeamFoundry/rays-watermill/pkg/drivers/sql
```

Underscore-import it in `main.go` (along with your preferred `database/sql` driver such as `github.com/jackc/pgx/v5/stdlib` or `github.com/go-sql-driver/mysql` if opening connections via `dsn`):

```go
import (
    _ "github.com/jackc/pgx/v5/stdlib" // registers database/sql driver named "pgx"

    _ "github.com/BeamFoundry/rays-watermill"
    _ "github.com/BeamFoundry/rays-watermill/pkg/drivers/sql"
)
```

## Schema Adapters & Delivery Constraints

Choose the `schemaAdapter` that matches your database and delivery requirements:

| `schemaAdapter` Value | Database | Supports Named Groups & `BROADCAST`? | Notes |
| :--- | :--- | :---: | :--- |
| `"postgres"` / `"postgresql"` / `""` | PostgreSQL | **Yes** | Offset-tracked Pub/Sub schema (`DefaultPostgreSQLSchema`). `BROADCAST` assigns group `"rays-broadcast-<subscriberID>"`. |
| `"mysql"` | MySQL | **Yes** | Offset-tracked Pub/Sub schema (`DefaultMySQLSchema`). `BROADCAST` assigns group `"rays-broadcast-<subscriberID>"`. |
| `"postgres-queue"` | PostgreSQL | **No** (single queue only) | High-throughput `FOR UPDATE SKIP LOCKED` queue (`PostgreSQLQueueSchema`). Rejects `BROADCAST` and any explicit or YAML `consumerGroup` with `WatermillConfigError`. |
| `"mysql-queue"` | MySQL | **No** (single queue only) | `FOR UPDATE SKIP LOCKED` queue (`MySQLQueueSchema`). Rejects `BROADCAST` and any explicit or YAML `consumerGroup` with `WatermillConfigError`. |

## Database Connection Resolution (`SQLDBProvider` vs Owned Pool)

The driver resolves its `*sql.DB` pool in two ways:

1. **Shared Pool via `SQLDBProvider` (Recommended with `rays-orm`):** Implement `SQLDBProvider` to return an existing `*sql.DB` pool for `instance`. The SQL driver **does not close** provider-supplied pools when shutting down.
2. **Owned Pool via `driver` + `dsn`:** If no `SQLDBProvider` Beam is registered (or it returns `nil`), the driver opens its own pool via `sql.Open(driver, dsn)`. Owned pools are **automatically closed** if publisher/subscriber construction fails and when the publisher/subscriber closes during shutdown. Owned subscriber wrappers also forward `SubscribeInitialize(topic string) error` to the underlying Watermill SQL subscriber.

```go
package config

import (
    stdsql "database/sql"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/sql"
)

type SharedSQLDBProvider struct {
    Component

    db *stdsql.DB `@:"Inject"`
}

func (p *SharedSQLDBProvider) SQLDB(instance string) (*stdsql.DB, Error) {
    if instance == "primary" {
        return p.db, nil
    }
    return nil, nil // Fall back to driver + dsn for other instances
}

var (
    _    SQLDBProvider = &SharedSQLDBProvider{}
    _, _               = any(&SharedSQLDBProvider{}).(Stereotype)
)
```

## Programmatic Configuration (`SQLConfigOverride`)

```go
package config

import (
    "time"

    wmsql "github.com/ThreeDotsLabs/watermill-sql/v4/pkg/sql"

    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays-watermill/pkg/drivers/sql"
)

type SQLMessagingCustomizer struct {
    Component
}

func (c *SQLMessagingCustomizer) SQLPublisherOverride(instance string, cfg *wmsql.PublisherConfig) {
    // Customize publisher schema adapter or AutoInitializeSchema
}

func (c *SQLMessagingCustomizer) SQLSubscriberOverride(instance string, cfg *wmsql.SubscriberConfig) {
    cfg.ResendInterval = 5 * time.Second
}

var (
    _    SQLConfigOverride = &SQLMessagingCustomizer{}
    _, _                   = any(&SQLMessagingCustomizer{}).(Stereotype)
)
```

## YAML Configuration

```yaml
rays:
  watermill:
    primary: sql
    drivers:
      sql:
        primary:
          driver: "pgx"               # Must match your imported database/sql driver ("pgx" for pgx/v5/stdlib, "postgres" for lib/pq, "mysql" for go-sql-driver/mysql; embedded primary default is "postgres")
          dsn: ""                     # Connection string (required unless SQLDBProvider is used)
          schemaAdapter: "postgres"   # "postgres" | "postgresql" | "postgres-queue" | "mysql" | "mysql-queue"
          autoInitializeSchema: true  # Automatically create Watermill SQL tables (embedded primary default is true; set explicitly on named instances)
          pollInterval: 1s            # Polling interval (defaults to 1s if <= 0)
          consumerGroup: ""           # Default competing consumer group (must be empty for *-queue schemas)
```
