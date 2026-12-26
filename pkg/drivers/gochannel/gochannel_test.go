package gochannel_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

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
	It("shares ref-counted instances, evicts closed channels, and enforces competing vs broadcast delivery", func() {
		ov := &customOverride{}
		eng := gochannel.NewEngine(nil, OptionalOf[gochannel.GoChannelConfigOverride](ov))

		pub, err := eng.Publisher("", nil)
		Expect(err).NotTo(HaveOccurred())
		subDefault1, err := eng.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		subDefault2, err := eng.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		subGroupB, err := eng.Subscriber("primary", messaging.SubscribeOptions{
			DeliveryMode:  messaging.DeliveryModeValues.COMPETING,
			ConsumerGroup: "group-b",
		}, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		subBC1, err := eng.Subscriber("primary", messaging.SubscribeOptions{
			DeliveryMode: messaging.DeliveryModeValues.BROADCAST,
		}, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		subBC2, err := eng.Subscriber("primary", messaging.SubscribeOptions{
			DeliveryMode: messaging.DeliveryModeValues.BROADCAST,
		}, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(ov.called).To(BeTrue())
		Expect(ov.instance).To(Equal("primary"))

		// Closing an extra handle does NOT close the shared channel while other handles are live
		extraPub, err := eng.Publisher("primary", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(extraPub.Close()).To(Succeed())
		Expect(extraPub.Close()).To(Succeed()) // idempotent
		Expect(extraPub.Publish("t1", message.NewMessage("x", nil))).To(HaveOccurred())

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		chDef1, subErr := subDefault1.Subscribe(ctx, "t1")
		Expect(subErr).NotTo(HaveOccurred())
		chDef2, subErr := subDefault2.Subscribe(ctx, "t1")
		Expect(subErr).NotTo(HaveOccurred())
		chGroupB, subErr := subGroupB.Subscribe(ctx, "t1")
		Expect(subErr).NotTo(HaveOccurred())
		chBC1, subErr := subBC1.Subscribe(ctx, "t1")
		Expect(subErr).NotTo(HaveOccurred())
		chBC2, subErr := subBC2.Subscribe(ctx, "t1")
		Expect(subErr).NotTo(HaveOccurred())

		var defTotal, groupBTotal, bc1Total, bc2Total atomic.Int32
		consume := func(ch <-chan *message.Message, counter *atomic.Int32) {
			go func() {
				for m := range ch {
					counter.Add(1)
					m.Ack()
				}
			}()
		}
		consume(chDef1, &defTotal)
		consume(chDef2, &defTotal)
		consume(chGroupB, &groupBTotal)
		consume(chBC1, &bc1Total)
		consume(chBC2, &bc2Total)

		const count = 10
		for range count {
			Expect(pub.Publish("t1", message.NewMessage(watermill.NewUUID(), []byte("ok")))).To(Succeed())
		}

		Eventually(defTotal.Load, 2*time.Second).Should(Equal(int32(count)))
		Eventually(groupBTotal.Load, 2*time.Second).Should(Equal(int32(count)))
		Eventually(bc1Total.Load, 2*time.Second).Should(Equal(int32(count)))
		Eventually(bc2Total.Load, 2*time.Second).Should(Equal(int32(count)))
		Consistently(defTotal.Load, 50*time.Millisecond).Should(Equal(int32(count)))

		// Closing a subscriber handle cancels its own competing and broadcast subscriptions
		// even while other handles keep the shared GoChannel open.
		earlySub, err := eng.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		earlyCh, subErr := earlySub.Subscribe(context.Background(), "t.handleclose")
		Expect(subErr).NotTo(HaveOccurred())
		earlyBC, err := eng.Subscriber("primary", messaging.SubscribeOptions{
			DeliveryMode: messaging.DeliveryModeValues.BROADCAST,
		}, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		earlyBCCh, subErr := earlyBC.Subscribe(context.Background(), "t.handleclose")
		Expect(subErr).NotTo(HaveOccurred())
		Expect(earlySub.Close()).To(Succeed())
		Expect(earlyBC.Close()).To(Succeed())
		Eventually(earlyCh, 2*time.Second).Should(BeClosed())
		Eventually(earlyBCCh, 2*time.Second).Should(BeClosed())

		// Worker context values, deadline, and cancellation propagate to forwarded messages,
		// and Ack() cancels the forwarded message context even while the worker remains active.
		type ctxKey string
		ackCtx, ackCancel := context.WithCancel(context.Background())
		defer ackCancel()
		ackCh, subErr := subDefault1.Subscribe(ackCtx, "t.wctx.ack")
		Expect(subErr).NotTo(HaveOccurred())
		Expect(pub.Publish("t.wctx.ack", message.NewMessage("wc-ack", []byte("hi")))).To(Succeed())
		ackMsg := <-ackCh
		Expect(ackMsg.Context().Err()).To(Succeed())
		ackMsg.Ack()
		Eventually(ackMsg.Context().Done(), 2*time.Second).Should(BeClosed())

		// Nack() also releases the per-delivery derived context even while the worker stays active
		Expect(pub.Publish("t.wctx.ack", message.NewMessage("wc-nack", []byte("retry")))).To(Succeed())
		nackMsg := <-ackCh
		Expect(nackMsg.Context().Err()).To(Succeed())
		nackMsg.Nack()
		Eventually(nackMsg.Context().Done(), 2*time.Second).Should(BeClosed())
		ackCancel()
		Eventually(ackCh, 2*time.Second).Should(BeClosed())

		soloCtx, soloCancel := context.WithTimeout(context.WithValue(context.Background(), ctxKey("worker"), "solo"), 5*time.Second)
		soloCh, subErr := subDefault1.Subscribe(soloCtx, "t.wctx.solo")
		Expect(subErr).NotTo(HaveOccurred())
		Expect(pub.Publish("t.wctx.solo", message.NewMessage("wc0", []byte("hi")))).To(Succeed())
		soloMsg := <-soloCh
		Expect(soloMsg.Context().Value(ctxKey("worker"))).To(Equal("solo"))
		Expect(soloMsg.Context().Value(ctxKey("missing"))).To(BeNil())
		_, hasDeadline := soloMsg.Context().Deadline()
		Expect(hasDeadline).To(BeTrue())
		soloCancel()
		Eventually(soloMsg.Context().Done(), 2*time.Second).Should(BeClosed())
		soloMsg.Ack()
		Eventually(soloCh, 2*time.Second).Should(BeClosed())

		// Canceling one worker in a 2-worker group leaves the sibling worker receiving messages.
		w1Ctx, w1Cancel := context.WithCancel(context.Background())
		w2Ctx, w2Cancel := context.WithCancel(context.Background())
		defer w2Cancel()
		w1Ch, subErr := subDefault1.Subscribe(w1Ctx, "t.wctx.pair")
		Expect(subErr).NotTo(HaveOccurred())
		w2Ch, subErr := subDefault2.Subscribe(w2Ctx, "t.wctx.pair")
		Expect(subErr).NotTo(HaveOccurred())
		w1Cancel()
		Eventually(w1Ch, 2*time.Second).Should(BeClosed())
		Expect(pub.Publish("t.wctx.pair", message.NewMessage("wc2", []byte("still-alive")))).To(Succeed())
		w2Msg := <-w2Ch
		Expect(w2Msg.UUID).To(Equal("wc2"))
		w2Msg.Ack()
		w2Cancel()
		Eventually(w2Ch, 2*time.Second).Should(BeClosed())

		// Test ctx cancel while blocked delivering to unconsumed worker (triggers msg.Nack path)
		unconsumedCtx, unconsumedCancel := context.WithCancel(context.Background())
		unconsumedCh, subErr := subDefault1.Subscribe(unconsumedCtx, "t.nack")
		Expect(subErr).NotTo(HaveOccurred())
		Expect(pub.Publish("t.nack", message.NewMessage("n1", nil))).To(Succeed())
		time.Sleep(15 * time.Millisecond)
		unconsumedCancel()
		Eventually(unconsumedCh, 2*time.Second).Should(BeClosed())

		// Test upstream close while competing worker is active
		activeCh, subErr := subDefault1.Subscribe(context.Background(), "t.close")
		Expect(subErr).NotTo(HaveOccurred())

		cancel()
		Expect(subDefault1.Close()).To(Succeed())
		Expect(subDefault1.Close()).To(Succeed()) // idempotent
		_, subErr = subDefault1.Subscribe(context.Background(), "t1")
		Expect(subErr).To(HaveOccurred())
		Expect(subDefault2.Close()).To(Succeed())
		Expect(subGroupB.Close()).To(Succeed())
		Expect(subBC1.Close()).To(Succeed())
		Expect(subBC2.Close()).To(Succeed())
		Expect(pub.Close()).To(Succeed())
		Eventually(activeCh, 2*time.Second).Should(BeClosed())

		// Re-acquiring after all handles closed creates a fresh open GoChannel
		freshPub, err := eng.Publisher("primary", nil)
		Expect(err).NotTo(HaveOccurred())
		freshSub, err := eng.Subscriber("primary", messaging.DefaultSubscribeOptions(), nil)
		Expect(err).NotTo(HaveOccurred())
		freshCtx, freshCancel := context.WithCancel(context.Background())
		defer freshCancel()
		freshCh, subErr := freshSub.Subscribe(freshCtx, "t.fresh")
		Expect(subErr).NotTo(HaveOccurred())
		Expect(freshPub.Publish("t.fresh", message.NewMessage("f1", []byte("hi")))).To(Succeed())
		msg := <-freshCh
		Expect(msg.UUID).To(Equal("f1"))
		msg.Ack()
		freshCancel()
		Expect(freshSub.Close()).To(Succeed())
		Expect(freshPub.Close()).To(Succeed())

		// Upstream channel closing while worker is idle closes the worker channel cleanly
		closedUpSub, err := eng.Subscriber("closed-up", messaging.DefaultSubscribeOptions(), nil)
		Expect(err).NotTo(HaveOccurred())
		restoreClosedUp := gochannel.SetSubscribeFunc(func(*wmgochannel.GoChannel, context.Context, string) (<-chan *message.Message, error) {
			ch := make(chan *message.Message)
			close(ch)
			return ch, nil
		})
		closedUpCh, subErr := closedUpSub.Subscribe(context.Background(), "t.closedup")
		restoreClosedUp()
		Expect(subErr).NotTo(HaveOccurred())
		Eventually(closedUpCh, 2*time.Second).Should(BeClosed())
		Expect(closedUpSub.Close()).To(Succeed())

		// Subscribe error from underlying GoChannel propagates cleanly without leaking group state
		errSub, err := eng.Subscriber("err-inst", messaging.DefaultSubscribeOptions(), nil)
		Expect(err).NotTo(HaveOccurred())
		restoreSub := gochannel.SetSubscribeFunc(func(*wmgochannel.GoChannel, context.Context, string) (<-chan *message.Message, error) {
			return nil, errors.New("subscribe boom")
		})
		_, subErr = errSub.Subscribe(context.Background(), "t.err")
		restoreSub()
		Expect(subErr).To(HaveOccurred())

		// Detached shared channel rejects competing group registration without panicking on nil map
		gochannel.DetachSharedChannel(errSub)
		_, subErr = errSub.Subscribe(context.Background(), "t.detached")
		Expect(subErr).To(HaveOccurred())
		Expect(errSub.Close()).To(Succeed())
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
