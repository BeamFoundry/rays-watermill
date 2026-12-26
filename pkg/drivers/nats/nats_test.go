package nats_test

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	wmnats "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/nats"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestNats(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Drivers/NATS Suite")
}

type noopPubSub struct{}

func (noopPubSub) Publish(string, ...*message.Message) error { return nil }
func (noopPubSub) Subscribe(context.Context, string) (<-chan *message.Message, error) {
	return nil, nil //nolint:nilnil // Stub subscriber for factory wiring tests
}
func (noopPubSub) Close() error { return nil }

type testOverride struct {
	Component
	pubCalled bool
	subCalled bool
}

func (o *testOverride) NatsPublisherOverride(_ string, _ *wmnats.PublisherConfig) { o.pubCalled = true }

func (o *testOverride) NatsSubscriberOverride(_ string, _ *wmnats.SubscriberConfig) {
	o.subCalled = true
}

type testTLS struct{ Component }

func (t *testTLS) NatsTLSConfig(_ string) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13}
}

var _ = Describe("NATS Driver", func() {
	It("covers real constructors on unreachable URL and full YAML/TLS/override/broadcast wiring", func() {
		// Real constructors return error immediately on invalid/unreachable port without hanging
		engReal := nats.NewEngine(nil, OptionalEmpty[nats.NatsConfigOverride](), OptionalEmpty[nats.NatsTLSConfigProvider]())
		_, err := engReal.Publisher("", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		_, err = engReal.Subscriber("", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		var pubCfg wmnats.PublisherConfig
		var subCfg wmnats.SubscriberConfig
		var pubErr, subErr error

		restore := nats.SetFactories(
			func(cfg wmnats.PublisherConfig, _ watermill.LoggerAdapter) (message.Publisher, error) {
				pubCfg = cfg
				if pubErr != nil {
					return nil, pubErr
				}
				return noopPubSub{}, nil
			},
			func(cfg wmnats.SubscriberConfig, _ watermill.LoggerAdapter) (message.Subscriber, error) {
				subCfg = cfg
				if subErr != nil {
					return nil, subErr
				}
				return noopPubSub{}, nil
			},
		)
		defer restore()

		Expect(GetContainer().LoadConfigAt(map[string]any{
			"nats": map[string]any{
				"primary": map[string]any{
					"url":              "nats://nats.local:4222",
					"queueGroupPrefix": "default-q",
					"subscribersCount": 2,
					"ackWaitTimeout":   "15s",
					"jetStream":        true,
					"autoProvision":    true,
					"durablePrefix":    "dur",
				},
				"secondary": map[string]any{
					"url": "",
				},
			},
		}, "rays.watermill.drivers")).To(Succeed())

		ov := &testOverride{}
		AddBeamFor(&nats.NatsConfigurationProperties{})
		AddBeamFor(&nats.NatsAutoConfig{})
		AddBeamFor(ov)
		AddBeamFor(&testTLS{})
		Expect(GetContainer().Initialize()).To(Succeed())

		engine := GetBeamDefaultInstance[WatermillDriverEngine]()
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.URL).To(Equal("nats://nats.local:4222"))
		Expect(pubCfg.NatsOptions).To(HaveLen(1))
		Expect(pubCfg.JetStream.Disabled).To(BeFalse())
		Expect(ov.pubCalled).To(BeTrue())

		// Named secondary with empty URL -> defaultURL, and unknown instance -> primary fallback
		_, err = engine.Publisher("secondary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.URL).To(Equal("nats://127.0.0.1:4222"))

		_, err = engine.Publisher("missing", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.URL).To(Equal("nats://nats.local:4222"))

		// BROADCAST clears QueueGroupPrefix and forces SubscribersCount=1 to avoid duplicate delivery
		bcOpts, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", bcOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.QueueGroupPrefix).To(BeEmpty())
		Expect(subCfg.SubscribersCount).To(Equal(1))
		Expect(subCfg.AckWaitTimeout).To(Equal(15 * time.Second))
		Expect(ov.subCalled).To(BeTrue())

		// COMPETING uses configured queueGroupPrefix & SubscribersCount, explicit group, and stable default
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.QueueGroupPrefix).To(Equal("default-q"))
		Expect(subCfg.SubscribersCount).To(Equal(2))

		cgOpts, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("workers"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("secondary", cgOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.QueueGroupPrefix).To(Equal("workers"))
		Expect(subCfg.SubscribersCount).To(Equal(1))
		Expect(subCfg.AckWaitTimeout).To(Equal(30 * time.Second))

		_, err = engine.Subscriber("secondary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.QueueGroupPrefix).To(Equal("rays-secondary"))

		pubErr = errors.New("pub err")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		subErr = errors.New("sub err")
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
	})
})
