package sql_test

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	wmsql "github.com/ThreeDotsLabs/watermill-sql/v4/pkg/sql"
	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/sql"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestSQL(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Drivers/SQL Suite")
}

type noopPubSub struct{}

func (noopPubSub) Publish(string, ...*message.Message) error { return nil }
func (noopPubSub) Subscribe(context.Context, string) (<-chan *message.Message, error) {
	return nil, nil //nolint:nilnil // Stub subscriber for factory wiring tests
}
func (noopPubSub) Close() error { return nil }

type initSubscriber struct {
	noopPubSub
	initErr   error
	initTopic string
}

func (s *initSubscriber) SubscribeInitialize(topic string) error {
	s.initTopic = topic
	return s.initErr
}

type trackingConnector struct {
	closed atomic.Int32
}

func (c *trackingConnector) Connect(context.Context) (driver.Conn, error) {
	return nil, errors.New("unused")
}

func (c *trackingConnector) Driver() driver.Driver { return nil }

func (c *trackingConnector) Close() error {
	c.closed.Add(1)
	return nil
}

type testOverride struct {
	Component
	pubCalled bool
	subCalled bool
}

func (o *testOverride) SQLPublisherOverride(_ string, _ *wmsql.PublisherConfig) { o.pubCalled = true }

func (o *testOverride) SQLSubscriberOverride(_ string, _ *wmsql.SubscriberConfig) { o.subCalled = true }

type testDBProvider struct {
	Component
	db  *stdsql.DB
	err Error
}

func (p *testDBProvider) SQLDB(_ string) (*stdsql.DB, Error) {
	return p.db, p.err
}

var _ = Describe("SQL Driver", func() {
	It("covers real constructors, schema validation, owned pool cleanup, SQLDBProvider, broadcast groups, and errors", func() {
		// Real Watermill constructors succeed with a SQLDBProvider-supplied pool and leave it open on Close
		provConn := &trackingConnector{}
		provDB := stdsql.OpenDB(provConn)
		defer func() { Expect(provDB.Close()).To(Succeed()) }()

		engReal := sql.NewEngine(
			nil,
			OptionalEmpty[sql.SQLConfigOverride](),
			OptionalOf[sql.SQLDBProvider](&testDBProvider{db: provDB}),
		)
		pubReal, err := engReal.Publisher("", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubReal.Close()).To(Succeed())

		subReal, err := engReal.Subscriber("", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subReal.Close()).To(Succeed())
		Expect(provConn.closed.Load()).To(Equal(int32(0)))

		// Missing DB provider & empty driver/dsn fails with config error
		engNoDB := sql.NewEngine(nil, OptionalEmpty[sql.SQLConfigOverride](), OptionalEmpty[sql.SQLDBProvider]())
		_, err = engNoDB.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillConfigErrorName))

		// SQLDBProvider returning error propagates immediately
		engProvErr := sql.NewEngine(
			nil,
			OptionalEmpty[sql.SQLConfigOverride](),
			OptionalOf[sql.SQLDBProvider](&testDBProvider{err: NewWatermillError(WatermillDriverErrorName, "db err")}),
		)
		_, err = engProvErr.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		var pubCfg wmsql.PublisherConfig
		var subCfg wmsql.SubscriberConfig
		var openErr, pubErr, subErr error
		var customSub message.Subscriber
		var lastOwnedConn *trackingConnector

		restore := sql.SetFactories(
			func(_, _ string) (*stdsql.DB, error) {
				if openErr != nil {
					return nil, openErr
				}
				lastOwnedConn = &trackingConnector{}
				return stdsql.OpenDB(lastOwnedConn), nil
			},
			func(_ wmsql.ContextExecutor, cfg wmsql.PublisherConfig, _ watermill.LoggerAdapter) (message.Publisher, error) {
				pubCfg = cfg
				if pubErr != nil {
					return nil, pubErr
				}
				return noopPubSub{}, nil
			},
			func(_ wmsql.Beginner, cfg wmsql.SubscriberConfig, _ watermill.LoggerAdapter) (message.Subscriber, error) {
				subCfg = cfg
				if subErr != nil {
					return nil, subErr
				}
				if customSub != nil {
					return customSub, nil
				}
				return noopPubSub{}, nil
			},
		)
		defer restore()

		Expect(GetContainer().LoadConfigAt(map[string]any{
			"sql": map[string]any{
				"primary": map[string]any{
					"driver":               "postgres",
					"dsn":                  "postgres://localhost/db",
					"schemaAdapter":        "postgres",
					"autoInitializeSchema": true,
					"pollInterval":         "2s",
					"consumerGroup":        "default-cg",
				},
				"pgq": map[string]any{
					"driver":        "postgres",
					"dsn":           "postgres://localhost/db",
					"schemaAdapter": "postgres-queue",
				},
				"pgqgroup": map[string]any{
					"driver":        "postgres",
					"dsn":           "postgres://localhost/db",
					"schemaAdapter": "postgres-queue",
					"consumerGroup": "bad-queue-group",
				},
				"my": map[string]any{
					"driver":        "mysql",
					"dsn":           "user:pass@/db",
					"schemaAdapter": "mysql",
				},
				"myq": map[string]any{
					"driver":        "mysql",
					"dsn":           "user:pass@/db",
					"schemaAdapter": "mysql-queue",
				},
				"badschema": map[string]any{
					"driver":        "postgres",
					"dsn":           "postgres://localhost/db",
					"schemaAdapter": "oracle",
				},
			},
		}, "rays.watermill.drivers")).To(Succeed())

		ov := &testOverride{}
		nilDBProv := &testDBProvider{} // returns nil, nil -> falls back to openSQLDB
		AddBeamFor(&sql.SQLConfigurationProperties{})
		AddBeamFor(&sql.SQLAutoConfig{})
		AddBeamFor(ov)
		AddBeamFor(nilDBProv)
		Expect(GetContainer().Initialize()).To(Succeed())

		engine := GetBeamDefaultInstance[WatermillDriverEngine]()
		for _, inst := range []string{"primary", "pgq", "my", "myq", "missing"} {
			p, pErr := engine.Publisher(inst, watermill.NopLogger{})
			Expect(pErr).NotTo(HaveOccurred())
			Expect(p.Publish("t", message.NewMessage("1", nil))).To(Succeed())
			ownedConn := lastOwnedConn
			Expect(p.Close()).To(Succeed())
			Expect(ownedConn.closed.Load()).To(Equal(int32(1)))
		}
		Expect(pubCfg.AutoInitializeSchema).To(BeTrue())
		Expect(ov.pubCalled).To(BeTrue())

		// Unknown schemaAdapter rejected in Publisher and Subscriber
		_, err = engine.Publisher("badschema", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		_, err = engine.Subscriber("badschema", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		// Queue schema allows empty-group competing delivery and closes owned pool on Close
		qSub, err := engine.Subscriber("pgq", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.ConsumerGroup).To(BeEmpty())
		Expect(subCfg.PollInterval).To(Equal(time.Second))
		_, subCallErr := qSub.Subscribe(context.Background(), "t")
		Expect(subCallErr).NotTo(HaveOccurred())
		// SubscribeInitialize is a safe no-op when underlying subscriber does not implement it
		qInit, ok := qSub.(message.SubscribeInitializer)
		Expect(ok).To(BeTrue())
		Expect(qInit.SubscribeInitialize("t")).To(Succeed())
		qOwned := lastOwnedConn
		Expect(qSub.Close()).To(Succeed())
		Expect(qOwned.closed.Load()).To(Equal(int32(1)))

		// ownedDBSubscriber forwards SubscribeInitialize when underlying subscriber implements it
		initStub := &initSubscriber{}
		customSub = initStub
		initSub, err := engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		customSub = nil
		Expect(err).NotTo(HaveOccurred())
		initIface, ok := initSub.(message.SubscribeInitializer)
		Expect(ok).To(BeTrue())
		Expect(initIface.SubscribeInitialize("orders.topic")).To(Succeed())
		Expect(initStub.initTopic).To(Equal("orders.topic"))
		Expect(initSub.Close()).To(Succeed())

		// Queue schema rejects BROADCAST, explicit ConsumerGroup, and configured consumerGroup
		bcAuto, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("pgq", bcAuto, watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillConfigErrorName))

		cgOpts, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("orders"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("pgq", cgOpts, watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillConfigErrorName))

		_, err = engine.Subscriber("pgqgroup", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillConfigErrorName))

		// Group-capable schema supports BROADCAST auto-UUID, named SubscriberID, and explicit ConsumerGroup
		sAuto, err := engine.Subscriber("my", bcAuto, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.ConsumerGroup).To(HavePrefix("rays-broadcast-"))
		Expect(subCfg.PollInterval).To(Equal(time.Second))
		Expect(ov.subCalled).To(BeTrue())
		Expect(sAuto.Close()).To(Succeed())

		bcNamed, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast(), messaging.WithSubscriberID("pod-7"))
		Expect(err).NotTo(HaveOccurred())
		sNamed, err := engine.Subscriber("primary", bcNamed, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.ConsumerGroup).To(Equal("rays-broadcast-pod-7"))
		Expect(subCfg.PollInterval).To(Equal(2 * time.Second))
		Expect(sNamed.Close()).To(Succeed())

		sCG, err := engine.Subscriber("primary", cgOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.ConsumerGroup).To(Equal("orders"))
		Expect(sCG.Close()).To(Succeed())

		// openSQLDB, newSQLPublisher, newSQLSubscriber errors close owned pools on failure
		openErr = errors.New("open failed")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		openErr = nil

		pubErr = errors.New("pub failed")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(lastOwnedConn.closed.Load()).To(Equal(int32(1)))
		pubErr = nil

		subErr = errors.New("sub failed")
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(lastOwnedConn.closed.Load()).To(Equal(int32(1)))
	})
})
