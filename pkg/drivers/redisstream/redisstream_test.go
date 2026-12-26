package redisstream_test

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
	wmredis "github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/redisstream"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestRedisStream(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Drivers/RedisStream Suite")
}

type noopPubSub struct{}

func (noopPubSub) Publish(string, ...*message.Message) error { return nil }
func (noopPubSub) Subscribe(context.Context, string) (<-chan *message.Message, error) {
	return nil, nil //nolint:nilnil // Stub subscriber for factory wiring tests
}
func (noopPubSub) Close() error { return nil }

type testOverride struct {
	Component
	clientCalled bool
	pubCalled    bool
	subCalled    bool
}

func (o *testOverride) RedisStreamClientOverride(_ string, opts *goredis.UniversalOptions) {
	o.clientCalled = true
	opts.ClientName = "custom"
}

func (o *testOverride) RedisStreamPublisherOverride(_ string, cfg *wmredis.PublisherConfig) {
	o.pubCalled = true
	cfg.DefaultMaxlen = 100
}

func (o *testOverride) RedisStreamSubscriberOverride(_ string, cfg *wmredis.SubscriberConfig) {
	o.subCalled = true
	cfg.BlockTime = 1
}

type testTLS struct {
	Component
}

func (t *testTLS) RedisStreamTLSConfig(_ string) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13}
}

var _ = Describe("RedisStream Driver", func() {
	It("builds default and real constructors, applies YAML/TLS/override, and maps broadcast vs competing groups", func() {
		// Cover default Watermill constructor wrappers (invalid nil-client fails fast without network)
		engReal := redisstream.NewEngine(nil, OptionalEmpty[redisstream.RedisStreamConfigOverride](), OptionalEmpty[redisstream.RedisStreamTLSConfigProvider]())
		pubReal, err := engReal.Publisher("", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubReal.Close()).To(Succeed())

		subReal, err := engReal.Subscriber("", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subReal.Close()).To(Succeed())

		// Test factories for YAML, TLS, override, BROADCAST, COMPETING, and error branches
		var capturedClientOpts *goredis.UniversalOptions
		var capturedPubCfg wmredis.PublisherConfig
		var capturedSubCfg wmredis.SubscriberConfig
		var pubErr, subErr error

		restore := redisstream.SetFactories(
			func(opts *goredis.UniversalOptions) goredis.UniversalClient {
				capturedClientOpts = opts
				return nil
			},
			func(cfg wmredis.PublisherConfig, _ watermill.LoggerAdapter) (message.Publisher, error) {
				capturedPubCfg = cfg
				if pubErr != nil {
					return nil, pubErr
				}
				return noopPubSub{}, nil
			},
			func(cfg wmredis.SubscriberConfig, _ watermill.LoggerAdapter) (message.Subscriber, error) {
				capturedSubCfg = cfg
				if subErr != nil {
					return nil, subErr
				}
				return noopPubSub{}, nil
			},
		)
		defer restore()

		Expect(GetContainer().LoadConfigAt(map[string]any{
			"redisstream": map[string]any{
				"primary": map[string]any{
					"host":          "redis.local",
					"port":          6380,
					"consumerGroup": "default-group",
					"maxLenApprox":  50,
				},
				"cluster": map[string]any{
					"addrs": []any{"r1:6379", "r2:6379"},
				},
			},
		}, "rays.watermill.drivers")).To(Succeed())

		ov := &testOverride{}
		AddBeamFor(&redisstream.RedisStreamConfigurationProperties{})
		AddBeamFor(&redisstream.RedisStreamAutoConfig{})
		AddBeamFor(ov)
		AddBeamFor(&testTLS{})
		Expect(GetContainer().Initialize()).To(Succeed())

		engine := GetBeamDefaultInstance[WatermillDriverEngine]()

		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(capturedClientOpts.Addrs).To(Equal([]string{"redis.local:6380"}))
		Expect(capturedClientOpts.TLSConfig).NotTo(BeNil())
		Expect(capturedClientOpts.ClientName).To(Equal("custom"))
		Expect(capturedPubCfg.DefaultMaxlen).To(Equal(int64(100)))
		Expect(ov.clientCalled && ov.pubCalled).To(BeTrue())

		// Named instance ("cluster") + fallback ("missing" -> "primary")
		_, err = engine.Publisher("cluster", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(capturedClientOpts.Addrs).To(Equal([]string{"r1:6379", "r2:6379"}))

		_, err = engine.Publisher("missing", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(capturedClientOpts.Addrs).To(Equal([]string{"redis.local:6380"}))

		// BROADCAST clears ConsumerGroup
		bcOpts, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast(), messaging.WithSubscriberID("pod-1"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", bcOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(capturedSubCfg.ConsumerGroup).To(BeEmpty())
		Expect(capturedSubCfg.Consumer).To(Equal("pod-1"))
		Expect(ov.subCalled).To(BeTrue())

		// COMPETING uses explicit group override and falls back to stable non-empty group when unconfigured
		cgOpts, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("orders-group"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", cgOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(capturedSubCfg.ConsumerGroup).To(Equal("orders-group"))

		_, err = engine.Subscriber("cluster", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(capturedSubCfg.ConsumerGroup).To(Equal("rays-cluster"))

		// Error propagation
		pubErr = errors.New("pub failed")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillDriverErrorName))

		subErr = errors.New("sub failed")
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillDriverErrorName))
	})
})
