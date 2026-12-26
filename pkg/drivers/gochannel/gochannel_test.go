package gochannel_test

import (
	"context"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	wmgochannel "github.com/ThreeDotsLabs/watermill/pubsub/gochannel"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/gochannel"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestGoChannel(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Drivers/GoChannel Suite")
}

type customOverride struct {
	Component
	instance string
	called   bool
}

func (o *customOverride) GoChannelConfigOverride(instance string, cfg *wmgochannel.Config) {
	o.called = true
	o.instance = instance
	cfg.OutputChannelBuffer = 128
}

var _ = Describe("GoChannel Driver", func() {
	It("creates and caches shared GoChannel instances per name with override and YAML config", func() {
		ov := &customOverride{}
		eng := gochannel.NewEngine(nil, OptionalOf[gochannel.GoChannelConfigOverride](ov))

		pub, err := eng.Publisher("", nil)
		Expect(err).NotTo(HaveOccurred())
		sub, err := eng.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(any(pub)).To(BeIdenticalTo(any(sub)))
		Expect(ov.called).To(BeTrue())
		Expect(ov.instance).To(Equal("primary"))

		ch, subErr := sub.Subscribe(context.Background(), "t1")
		Expect(subErr).NotTo(HaveOccurred())
		Expect(pub.Publish("t1", message.NewMessage("1", []byte("ok")))).To(Succeed())
		msg := <-ch
		Expect(msg.UUID).To(Equal("1"))
		msg.Ack()
		Expect(pub.Close()).To(Succeed())
	})

	It("wires GoChannelAutoConfig from rays.watermill.drivers.gochannel YAML", func() {
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"gochannel": map[string]any{
				"primary": map[string]any{
					"outputChannelBuffer":            32,
					"persistent":                     false,
					"blockPublishUntilSubscriberAck": false,
				},
				"events": map[string]any{
					"outputChannelBuffer": 16,
				},
			},
		}, "rays.watermill.drivers")).To(Succeed())

		AddBeamFor(&gochannel.GoChannelConfigurationProperties{})
		AddBeamFor(&gochannel.GoChannelAutoConfig{})
		Expect(GetContainer().Initialize()).To(Succeed())

		engine := GetBeamDefaultInstance[WatermillDriverEngine]()
		pubPrimary, err := engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		pubEvents, err := engine.Publisher("events", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		pubFallback, err := engine.Publisher("unconfigured", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())

		Expect(pubPrimary).NotTo(BeIdenticalTo(pubEvents))
		Expect(pubPrimary.Close()).To(Succeed())
		Expect(pubEvents.Close()).To(Succeed())
		Expect(pubFallback.Close()).To(Succeed())
	})
})
