package amqp_test

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
	wmamqp "github.com/ThreeDotsLabs/watermill-amqp/v3/pkg/amqp"
	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/amqp"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestAMQP(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Drivers/AMQP Suite")
}

type noopPubSub struct{}

func (noopPubSub) Publish(string, ...*message.Message) error { return nil }
func (noopPubSub) Subscribe(context.Context, string) (<-chan *message.Message, error) {
	return nil, nil //nolint:nilnil // Stub subscriber for factory wiring tests
}
func (noopPubSub) Close() error { return nil }

type testOverride struct {
	Component
	called bool
}

func (o *testOverride) AMQPConfigOverride(_ string, cfg *wmamqp.Config) {
	o.called = true
	cfg.Consume.Consumer = "rays"
}

type testTLS struct{ Component }

func (t *testTLS) AMQPTLSConfig(_ string) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13}
}

type badURIOverride struct{}

func (badURIOverride) AMQPConfigOverride(_ string, cfg *wmamqp.Config) {
	cfg.Connection.AmqpURI = "://bad-uri"
}

var _ = Describe("AMQP Driver", func() {
	It("validates default constructors and wires YAML, TLS, override, broadcast, and competing queues", func() {
		engReal := amqp.NewEngine(nil, OptionalOf[amqp.AMQPConfigOverride](badURIOverride{}), OptionalEmpty[amqp.AMQPTLSConfigProvider]())
		_, err := engReal.Publisher("", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		_, err = engReal.Subscriber("", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		var pubCfg, subCfg wmamqp.Config
		var pubErr, subErr error

		restore := amqp.SetFactories(
			func(cfg wmamqp.Config, _ watermill.LoggerAdapter) (message.Publisher, error) {
				pubCfg = cfg
				if pubErr != nil {
					return nil, pubErr
				}
				return noopPubSub{}, nil
			},
			func(cfg wmamqp.Config, _ watermill.LoggerAdapter) (message.Subscriber, error) {
				subCfg = cfg
				if subErr != nil {
					return nil, subErr
				}
				return noopPubSub{}, nil
			},
		)
		defer restore()

		Expect(GetContainer().LoadConfigAt(map[string]any{
			"amqp": map[string]any{
				"primary": map[string]any{
					"url":          "amqp://rabbit.local:5672/",
					"exchangeType": "topic",
				},
				"defaulturl": map[string]any{},
			},
		}, "rays.watermill.drivers")).To(Succeed())

		ov := &testOverride{}
		AddBeamFor(&amqp.AMQPConfigurationProperties{})
		AddBeamFor(&amqp.AMQPAutoConfig{})
		AddBeamFor(ov)
		AddBeamFor(&testTLS{})
		Expect(GetContainer().Initialize()).To(Succeed())

		engine := GetBeamDefaultInstance[WatermillDriverEngine]()
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.Connection.AmqpURI).To(Equal("amqp://rabbit.local:5672/"))
		Expect(pubCfg.Exchange.Type).To(Equal("topic"))
		Expect(pubCfg.Connection.TLSConfig).NotTo(BeNil())
		Expect(ov.called).To(BeTrue())

		_, err = engine.Publisher("defaulturl", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.Connection.AmqpURI).To(Equal("amqp://127.0.0.1:5672/"))

		_, err = engine.Publisher("missing", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.Connection.AmqpURI).To(Equal("amqp://rabbit.local:5672/"))

		// BROADCAST with auto-generated ID and explicit SubscriberID
		bcAuto, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", bcAuto, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.Exchange.Durable).To(Equal(pubCfg.Exchange.Durable))
		Expect(subCfg.Exchange.Durable).To(BeTrue())
		Expect(subCfg.Exchange.GenerateName("orders")).To(Equal(pubCfg.Exchange.GenerateName("orders")))
		Expect(subCfg.Queue.Durable).To(BeFalse())
		Expect(subCfg.Queue.AutoDelete).To(BeTrue())

		bcNamed, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast(), messaging.WithSubscriberID("pod-1"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", bcNamed, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.Queue.GenerateName("orders")).To(Equal("orders_pod-1"))

		// COMPETING with group and without group
		cgOpts, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("billing"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", cgOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.Queue.Durable).To(BeTrue())
		Expect(subCfg.Queue.GenerateName("orders")).To(Equal("orders_billing"))

		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.Queue.Durable).To(BeTrue())
		Expect(subCfg.Queue.GenerateName("orders")).To(Equal("orders"))
		Expect(subCfg.Exchange.GenerateName("orders")).To(Equal(pubCfg.Exchange.GenerateName("orders")))

		pubErr = errors.New("pub err")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		subErr = errors.New("sub err")
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
	})
})
