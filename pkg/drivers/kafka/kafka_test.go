package kafka_test

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
	wmkafka "github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/kafka"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestKafka(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Drivers/Kafka Suite")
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

func (o *testOverride) KafkaPublisherOverride(_ string, _ *wmkafka.PublisherConfig) {
	o.pubCalled = true
}

func (o *testOverride) KafkaSubscriberOverride(_ string, _ *wmkafka.SubscriberConfig) {
	o.subCalled = true
}

type testTLS struct{ Component }

func (t *testTLS) KafkaTLSConfig(_ string) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13}
}

type invalidBrokerOverride struct{}

func (invalidBrokerOverride) KafkaPublisherOverride(_ string, cfg *wmkafka.PublisherConfig) {
	cfg.Brokers = nil
}

func (invalidBrokerOverride) KafkaSubscriberOverride(_ string, cfg *wmkafka.SubscriberConfig) {
	cfg.Brokers = nil
}

var _ = Describe("Kafka Driver", func() {
	It("validates default constructors and wires YAML, TLS, overrides, broadcast, and competing groups", func() {
		// Real constructors fail validation immediately when Brokers is empty (no network dial)
		engReal := kafka.NewEngine(nil, OptionalOf[kafka.KafkaConfigOverride](invalidBrokerOverride{}), OptionalEmpty[kafka.KafkaTLSConfigProvider]())
		_, err := engReal.Publisher("", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		_, err = engReal.Subscriber("", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		var pubCfg wmkafka.PublisherConfig
		var subCfg wmkafka.SubscriberConfig
		var pubErr, subErr error

		restore := kafka.SetFactories(
			func(cfg wmkafka.PublisherConfig, _ watermill.LoggerAdapter) (message.Publisher, error) {
				pubCfg = cfg
				if pubErr != nil {
					return nil, pubErr
				}
				return noopPubSub{}, nil
			},
			func(cfg wmkafka.SubscriberConfig, _ watermill.LoggerAdapter) (message.Subscriber, error) {
				subCfg = cfg
				if subErr != nil {
					return nil, subErr
				}
				return noopPubSub{}, nil
			},
		)
		defer restore()

		Expect(GetContainer().LoadConfigAt(map[string]any{
			"kafka": map[string]any{
				"primary": map[string]any{
					"brokers":       []any{"k1:9092", "k2:9092"},
					"consumerGroup": "default-cg",
				},
				"local": map[string]any{},
			},
		}, "rays.watermill.drivers")).To(Succeed())

		ov := &testOverride{}
		AddBeamFor(&kafka.KafkaConfigurationProperties{})
		AddBeamFor(&kafka.KafkaAutoConfig{})
		AddBeamFor(ov)
		AddBeamFor(&testTLS{})
		Expect(GetContainer().Initialize()).To(Succeed())

		engine := GetBeamDefaultInstance[WatermillDriverEngine]()
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.Brokers).To(Equal([]string{"k1:9092", "k2:9092"}))
		Expect(pubCfg.OverwriteSaramaConfig.Net.TLS.Enable).To(BeTrue())
		Expect(pubCfg.OverwriteSaramaConfig.Producer.Return.Successes).To(BeTrue())
		Expect(ov.pubCalled).To(BeTrue())

		_, err = engine.Publisher("local", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.Brokers).To(Equal([]string{"127.0.0.1:9092"}))

		_, err = engine.Publisher("missing", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.Brokers).To(Equal([]string{"k1:9092", "k2:9092"}))

		bcOpts, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", bcOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.ConsumerGroup).To(BeEmpty())
		Expect(ov.subCalled).To(BeTrue())

		cgOpts, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("orders"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", cgOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.ConsumerGroup).To(Equal("orders"))

		// Default COMPETING without configured consumerGroup gets a stable non-empty fallback
		_, err = engine.Subscriber("local", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.ConsumerGroup).To(Equal("rays-local"))

		pubErr = errors.New("pub err")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		subErr = errors.New("sub err")
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
	})
})
