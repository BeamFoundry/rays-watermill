package googlecloud_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
	wmgcp "github.com/ThreeDotsLabs/watermill-googlecloud/v2/pkg/googlecloud"
	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/googlecloud"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestGoogleCloud(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Drivers/GoogleCloud Suite")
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

func (o *testOverride) GoogleCloudPublisherOverride(_ string, _ *wmgcp.PublisherConfig) {
	o.pubCalled = true
}

func (o *testOverride) GoogleCloudSubscriberOverride(_ string, _ *wmgcp.SubscriberConfig) {
	o.subCalled = true
}

var _ = Describe("GoogleCloud Pub/Sub Driver", func() {
	It("covers real constructors on missing project and wires YAML, overrides, broadcast, and consumer groups", func() {
		// Real constructors: NewPublisher requires credentials/project; NewSubscriber validates config lazily
		engReal := googlecloud.NewEngine(nil, OptionalEmpty[googlecloud.GoogleCloudConfigOverride]())
		_, err := engReal.Publisher("", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		subReal, err := engReal.Subscriber("", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subReal.Close()).To(Succeed())

		var pubCfg wmgcp.PublisherConfig
		var subCfg wmgcp.SubscriberConfig
		var pubErr, subErr error

		restore := googlecloud.SetFactories(
			func(cfg wmgcp.PublisherConfig, _ watermill.LoggerAdapter) (message.Publisher, error) {
				pubCfg = cfg
				if pubErr != nil {
					return nil, pubErr
				}
				return noopPubSub{}, nil
			},
			func(cfg wmgcp.SubscriberConfig, _ watermill.LoggerAdapter) (message.Subscriber, error) {
				subCfg = cfg
				if subErr != nil {
					return nil, subErr
				}
				return noopPubSub{}, nil
			},
		)
		defer restore()

		Expect(GetContainer().LoadConfigAt(map[string]any{
			"googlecloud": map[string]any{
				"primary": map[string]any{
					"projectId":                        "my-gcp-project",
					"topicProjectId":                   "shared-topics",
					"doNotCreateTopicIfMissing":        true,
					"doNotCreateSubscriptionIfMissing": true,
				},
				"analytics": map[string]any{
					"projectId": "analytics-proj",
				},
			},
		}, "rays.watermill.drivers")).To(Succeed())

		ov := &testOverride{}
		AddBeamFor(&googlecloud.GoogleCloudConfigurationProperties{})
		AddBeamFor(&googlecloud.GoogleCloudAutoConfig{})
		AddBeamFor(ov)
		Expect(GetContainer().Initialize()).To(Succeed())

		engine := GetBeamDefaultInstance[WatermillDriverEngine]()
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.ProjectID).To(Equal("my-gcp-project"))
		Expect(pubCfg.DoNotCreateTopicIfMissing).To(BeTrue())
		Expect(ov.pubCalled).To(BeTrue())

		_, err = engine.Publisher("analytics", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.ProjectID).To(Equal("analytics-proj"))

		_, err = engine.Publisher("missing", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubCfg.ProjectID).To(Equal("my-gcp-project"))

		// BROADCAST auto-UUID and named SubscriberID
		bcAuto, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", bcAuto, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subCfg.GenerateSubscriptionName("events")).To(HavePrefix("events-"))
		Expect(ov.subCalled).To(BeTrue())

		bcNamed, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast(), messaging.WithSubscriberID("pod-9"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", bcNamed, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		bcName := subCfg.GenerateSubscriptionName("events.v1")
		Expect(bcName).To(HavePrefix("events-v1-pod-9-"))

		// COMPETING with consumer group: unambiguous encoding prevents (a-b, c) == (a, b-c) collisions
		cgC, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("c"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", cgC, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		subName1 := subCfg.GenerateSubscriptionName("a-b")

		cgBC, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("b-c"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", cgBC, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		subName2 := subCfg.GenerateSubscriptionName("a")
		Expect(subName1).NotTo(Equal(subName2))

		// Long topic/group stays capped at 255 characters without colliding
		longSub1 := subCfg.GenerateSubscriptionName(strings.Repeat("t", 250) + "1")
		longSub2 := subCfg.GenerateSubscriptionName(strings.Repeat("t", 250) + "2")
		Expect(longSub1).To(HaveLen(255))
		Expect(longSub2).To(HaveLen(255))
		Expect(longSub1).NotTo(Equal(longSub2))

		pubErr = errors.New("pub err")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		subErr = errors.New("sub err")
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
	})
})
