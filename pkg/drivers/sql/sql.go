package sql

import (
	stdsql "database/sql"
	"strings"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	wmsql "github.com/ThreeDotsLabs/watermill-sql/v4/pkg/sql"
	"github.com/ThreeDotsLabs/watermill/message"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultInstance     = "primary"
	defaultSchema       = "postgres"
	defaultPollInterval = time.Second
)

// SQLConfigOverride can be implemented by a Rays Beam to customize Watermill SQL configs per instance.
type SQLConfigOverride interface {
	SQLPublisherOverride(instance string, config *wmsql.PublisherConfig)
	SQLSubscriberOverride(instance string, config *wmsql.SubscriberConfig)
}

// SQLDBProvider can be implemented by a Rays Beam (for example bridging rays-orm) to
// supply an existing [*stdsql.DB] connection pool for instance.
type SQLDBProvider interface {
	SQLDB(instance string) (*stdsql.DB, Error)
}

type sqlInstanceConfig struct {
	driver               string
	dsn                  string
	schemaAdapter        string
	consumerGroup        string
	pollInterval         time.Duration
	autoInitializeSchema bool
}

func resolveAdapters(schemaName string) (wmsql.SchemaAdapter, wmsql.OffsetsAdapter, Error) {
	switch strings.ToLower(strings.TrimSpace(schemaName)) {
	case "", "postgres", "postgresql":
		return wmsql.DefaultPostgreSQLSchema{}, wmsql.DefaultPostgreSQLOffsetsAdapter{}, nil
	case "postgres-queue":
		return wmsql.PostgreSQLQueueSchema{}, wmsql.PostgreSQLQueueOffsetsAdapter{}, nil
	case "mysql":
		return wmsql.DefaultMySQLSchema{}, wmsql.DefaultMySQLOffsetsAdapter{}, nil
	case "mysql-queue":
		return wmsql.MySQLQueueSchema{}, wmsql.MySQLQueueOffsetsAdapter{}, nil
	default:
		return nil, nil, NewWatermillError(WatermillConfigErrorName, "unknown sql schemaAdapter", "schemaAdapter", schemaName)
	}
}

// SQLConfigurationProperties binds `rays.watermill.drivers.sql` YAML configuration.
type SQLConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill.drivers"`
	sql                     map[string]sqlInstanceConfig
}

var _, _ = any(&SQLConfigurationProperties{}).(Stereotype)

func (p *SQLConfigurationProperties) configFor(instance string) sqlInstanceConfig {
	if p != nil {
		if cfg, ok := p.sql[instance]; ok {
			return cfg
		}
		if cfg, ok := p.sql[defaultInstance]; ok {
			return cfg
		}
	}
	return sqlInstanceConfig{
		schemaAdapter:        defaultSchema,
		autoInitializeSchema: true,
		pollInterval:         defaultPollInterval,
	}
}

var (
	openSQLDB       = stdsql.Open
	newSQLPublisher = func(db wmsql.ContextExecutor, cfg wmsql.PublisherConfig, logger watermill.LoggerAdapter) (message.Publisher, error) {
		return wmsql.NewPublisher(db, cfg, logger)
	}
	newSQLSubscriber = func(db wmsql.Beginner, cfg wmsql.SubscriberConfig, logger watermill.LoggerAdapter) (message.Subscriber, error) {
		return wmsql.NewSubscriber(db, cfg, logger)
	}
)

// Engine implements [WatermillDriverEngine] backed by Watermill SQL (PostgreSQL / MySQL).
type Engine struct {
	props      *SQLConfigurationProperties
	override   Optional[SQLConfigOverride]
	dbProvider Optional[SQLDBProvider]
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone SQL [WatermillDriverEngine].
func NewEngine(
	props *SQLConfigurationProperties,
	override Optional[SQLConfigOverride],
	dbProvider Optional[SQLDBProvider],
) *Engine {
	return &Engine{
		props:      props,
		override:   override,
		dbProvider: dbProvider,
	}
}

func (e *Engine) resolveDB(instance string, cfg *sqlInstanceConfig) (*stdsql.DB, Error) {
	if provider, ok := e.dbProvider.Get(); ok {
		db, err := provider.SQLDB(instance)
		if err != nil {
			return nil, err
		}
		if db != nil {
			return db, nil
		}
	}
	if cfg.driver == "" || cfg.dsn == "" {
		return nil, NewWatermillError(
			WatermillConfigErrorName,
			"sql driver requires either a SQLDBProvider or non-empty driver and dsn",
			"instance", instance,
		)
	}
	db, err := openSQLDB(cfg.driver, cfg.dsn)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "sql", "instance", instance)
	}
	return db, nil
}

// Publisher implements [WatermillDriverEngine].
func (e *Engine) Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	schema, _, err := resolveAdapters(cfg.schemaAdapter)
	if err != nil {
		return nil, err
	}
	db, err := e.resolveDB(instance, &cfg)
	if err != nil {
		return nil, err
	}
	pubCfg := wmsql.PublisherConfig{
		SchemaAdapter:        schema,
		AutoInitializeSchema: cfg.autoInitializeSchema,
	}
	if ov, ok := e.override.Get(); ok {
		ov.SQLPublisherOverride(instance, &pubCfg)
	}
	pub, pubErr := newSQLPublisher(wmsql.BeginnerFromStdSQL(db), pubCfg, logger)
	if pubErr != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, pubErr, "driver", "sql", "instance", instance)
	}
	return pub, nil
}

// Subscriber implements [WatermillDriverEngine].
func (e *Engine) Subscriber(instance string, opts messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	schema, offsets, err := resolveAdapters(cfg.schemaAdapter)
	if err != nil {
		return nil, err
	}
	db, err := e.resolveDB(instance, &cfg)
	if err != nil {
		return nil, err
	}
	group := cfg.consumerGroup
	if opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST {
		id := opts.SubscriberID
		if id == "" {
			id = watermill.NewUUID()
		}
		group = "rays-broadcast-" + id
	} else if opts.ConsumerGroup != "" {
		group = opts.ConsumerGroup
	}
	poll := cfg.pollInterval
	if poll <= 0 {
		poll = defaultPollInterval
	}
	subCfg := wmsql.SubscriberConfig{
		ConsumerGroup:    group,
		PollInterval:     poll,
		SchemaAdapter:    schema,
		OffsetsAdapter:   offsets,
		InitializeSchema: cfg.autoInitializeSchema,
	}
	if ov, ok := e.override.Get(); ok {
		ov.SQLSubscriberOverride(instance, &subCfg)
	}
	sub, subErr := newSQLSubscriber(wmsql.BeginnerFromStdSQL(db), subCfg, logger)
	if subErr != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, subErr, "driver", "sql", "instance", instance)
	}
	return sub, nil
}

// SQLAutoConfig registers the qualified `sql` [WatermillDriverEngine] Beam.
type SQLAutoConfig struct {
	Configuration

	props      *SQLConfigurationProperties `@:"Inject"`
	override   Optional[SQLConfigOverride] `@:"Inject"`
	dbProvider Optional[SQLDBProvider]     `@:"Inject"`
}

var _, _ = any(&SQLAutoConfig{}).(Stereotype)

// SQL registers the qualified `sql` [WatermillDriverEngine].
func (a *SQLAutoConfig) SQL(_ struct {
	Qualifier `Name:"sql"`
},
) WatermillDriverEngine {
	return NewEngine(a.props, a.override, a.dbProvider)
}
