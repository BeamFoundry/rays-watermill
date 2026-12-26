package router_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/gochannel"
	"github.com/BeamFoundry/rays-watermill/pkg/router"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	"github.com/BeamFoundry/rays/pkg/tx"
)

func TestRouter(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Router Suite")
}

type customMw struct {
	fn message.HandlerMiddleware
}

func (m *customMw) Middleware() message.HandlerMiddleware { return m.fn }

type pubDecorator struct {
	err    Error
	wrap   bool
	called atomic.Int32
}

func (d *pubDecorator) DecoratePublisher(_ string, pub message.Publisher) (message.Publisher, Error) {
	d.called.Add(1)
	if d.err != nil {
		return nil, d.err
	}
	if d.wrap {
		return pub, nil
	}
	//nolint:nilnil // Testing decorator returning nil publisher to keep original
	return nil, nil
}

type subDecorator struct {
	err    Error
	wrap   bool
	called atomic.Int32
}

func (d *subDecorator) DecorateSubscriber(_ string, sub message.Subscriber) (message.Subscriber, Error) {
	d.called.Add(1)
	if d.err != nil {
		return nil, d.err
	}
	if d.wrap {
		return sub, nil
	}
	//nolint:nilnil // Testing decorator returning nil subscriber to keep original
	return nil, nil
}

type stubPubSub struct {
	pubErr   error
	subErr   error
	closeErr error
	onSub    func()
}

func (s *stubPubSub) Publish(_ string, _ ...*message.Message) error {
	return s.pubErr
}

func (s *stubPubSub) Subscribe(_ context.Context, _ string) (<-chan *message.Message, error) {
	if s.onSub != nil {
		s.onSub()
	}
	if s.subErr != nil {
		return nil, s.subErr
	}
	ch := make(chan *message.Message)
	close(ch)
	return ch, nil
}

func (s *stubPubSub) Close() error {
	return s.closeErr
}

type emittingSub struct {
	msg            *message.Message
	onFirstDeliver func()
}

func (s *emittingSub) Subscribe(ctx context.Context, _ string) (<-chan *message.Message, error) {
	if s.onFirstDeliver != nil {
		s.onFirstDeliver()
	}
	ch := make(chan *message.Message, 1)
	msg := s.msg
	if msg == nil {
		msg = message.NewMessage("emit-1", []byte("x"))
	}
	ch <- msg
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch, nil
}

func (s *emittingSub) Close() error { return nil }

type recordingPub struct {
	onPublish func()
}

func (p *recordingPub) Publish(_ string, _ ...*message.Message) error {
	if p.onPublish != nil {
		p.onPublish()
	}
	return nil
}

func (p *recordingPub) Close() error { return nil }

type initStubPubSub struct {
	stubPubSub
	initTopic string
}

func (s *initStubPubSub) SubscribeInitialize(topic string) error {
	s.initTopic = topic
	return nil
}

type stubEngine struct {
	pub    message.Publisher
	sub    message.Subscriber
	pubErr Error
	subErr Error
}

func (e *stubEngine) Publisher(_ string, _ watermill.LoggerAdapter) (message.Publisher, Error) {
	if e.pubErr != nil {
		return nil, e.pubErr
	}
	return e.pub, nil
}

func (e *stubEngine) Subscriber(_ string, _ messaging.SubscribeOptions, _ watermill.LoggerAdapter) (message.Subscriber, Error) {
	if e.subErr != nil {
		return nil, e.subErr
	}
	return e.sub, nil
}

var _ = Describe("RouterManager and WatermillMessagingProvider", func() {
	It("publishes, subscribes dynamically, applies middlewares, poison queue, and closes cleanly", func() {
		engine := gochannel.NewEngine(nil, OptionalEmpty[gochannel.GoChannelConfigOverride]())
		var mwHits atomic.Int32
		cm := &customMw{
			fn: func(h message.HandlerFunc) message.HandlerFunc {
				return func(msg *message.Message) ([]*message.Message, error) {
					mwHits.Add(1)
					return h(msg)
				}
			},
		}
		nilMw := &customMw{fn: nil}
		pDec := &pubDecorator{wrap: true}
		pDecNoop := &pubDecorator{wrap: false}
		sDec := &subDecorator{wrap: true}
		sDecNoop := &subDecorator{wrap: false}
		txMgr := tx.DefaultTransactionManager{}.New()

		cfg := router.ProviderConfig{
			Primary: "",
			Router: RouterConfig{
				CloseTimeout: 5 * time.Second,
				Middlewares: MiddlewareConfig{
					Recoverer:        true,
					CorrelationID:    true,
					Timeout:          2 * time.Second,
					PoisonQueueTopic: "dlq.topic",
					Retry: RetryMiddlewareConfig{
						MaxRetries:      1,
						InitialInterval: 5 * time.Millisecond,
						MaxInterval:     10 * time.Millisecond,
						Multiplier:      1.0,
					},
				},
			},
		}

		prov, err := router.NewWatermillMessagingProvider(
			&cfg,
			map[string]WatermillDriverEngine{"gochannel": engine},
			[]WatermillMiddleware{nil, cm, nilMw},
			[]WatermillPublisherDecorator{nil, pDec, pDecNoop},
			[]WatermillSubscriberDecorator{nil, sDec, sDecNoop},
			txMgr,
			nil,
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(prov.Close()).To(Succeed()) }()

		Expect(prov.Router()).NotTo(BeNil())
		Expect(prov.Logger()).NotTo(BeNil())

		access := prov.Access()
		Expect(access.Router()).To(BeIdenticalTo(prov.Router()))
		Expect(access.Logger()).To(BeIdenticalTo(prov.Logger()))
		rawPub, err := access.Publisher("default")
		Expect(err).NotTo(HaveOccurred())
		Expect(rawPub).NotTo(BeNil())
		// Closing WatermillAccess publisher/subscriber views cancels only that view's subscriptions
		// and keeps shared provider handles live.
		Expect(rawPub.Publish("access.noop", message.NewMessage("ap1", nil))).To(Succeed())
		Expect(rawPub.Close()).To(Succeed())
		rawSub, err := access.Subscriber("gochannel:primary", messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(rawSub).NotTo(BeNil())
		//nolint:staticcheck // Intentionally testing nil context fallback on WatermillAccess subscriber view
		rawCh, rawSubErr := rawSub.Subscribe(nil, "access.noop")
		Expect(rawSubErr).NotTo(HaveOccurred())
		Expect(rawSub.(message.SubscribeInitializer).SubscribeInitialize("access.noop")).To(Succeed())
		Expect(rawSub.Close()).To(Succeed())
		Expect(rawSub.Close()).To(Succeed()) // idempotent
		Eventually(rawCh, 2*time.Second).Should(BeClosed())
		_, rawSubErr = rawSub.Subscribe(context.Background(), "access.afterclose")
		Expect(rawSubErr).To(HaveOccurred())
		_, err = access.Subscriber("default", messaging.WithBroadcast(), messaging.WithConsumerGroup("bad"))
		Expect(err).To(HaveOccurred())

		ps, err := prov.Provide("default")
		Expect(err).NotTo(HaveOccurred())
		ps2, err := prov.Provide("gochannel:primary")
		Expect(err).NotTo(HaveOccurred())
		Expect(ps2).NotTo(BeIdenticalTo(ps))

		pub, err := prov.Publisher("gochannel")
		Expect(err).NotTo(HaveOccurred())
		Expect(pub).NotTo(BeNil())
		sub, err := prov.Subscriber("gochannel:")
		Expect(err).NotTo(HaveOccurred())
		Expect(sub).NotTo(BeNil())

		// Subscribe first handler (lazy-starts router)
		var mu sync.Mutex
		var received []string
		doneCh := make(chan struct{}, 4)

		s1, err := ps.Subscribe(context.Background(), "orders", func(_ context.Context, m *messaging.Message) Error {
			mu.Lock()
			received = append(received, m.ID+":"+m.Metadata.Get("env"))
			mu.Unlock()
			doneCh <- struct{}{}
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(s1.Topic()).To(Equal("orders"))

		// Second subscription added AFTER router is already running (also tests nil ctx fallback)
		var dlqReceived atomic.Int32
		//nolint:staticcheck // Intentionally testing nil context fallback in dynamic AddSubscription
		s2, err := ps2.Subscribe(nil, "dlq.topic", func(_ context.Context, _ *messaging.Message) Error {
			dlqReceived.Add(1)
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())

		// Flaky handler: fails once then succeeds on retry -> runs twice and does NOT publish to poison queue
		var flakyAttempts atomic.Int32
		_, err = ps2.Subscribe(context.Background(), "flaky", func(_ context.Context, _ *messaging.Message) Error {
			if flakyAttempts.Add(1) == 1 {
				return NewWatermillError(WatermillErrorName, "transient failure")
			}
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())

		// Panicking handler: Recoverer turns panic into error -> Retry retries -> PoisonQueue dead-letters it
		var panicAttempts atomic.Int32
		_, err = ps2.Subscribe(context.Background(), "panicking", func(_ context.Context, _ *messaging.Message) Error {
			panicAttempts.Add(1)
			panic("handler panic")
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())

		// Always-failing handler -> retried once -> routed to poison queue
		_, err = ps2.Subscribe(context.Background(), "failing", func(_ context.Context, _ *messaging.Message) Error {
			return NewWatermillError(WatermillErrorName, "always fail")
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())

		// Publish immediately + via WithAfterCommit
		Expect(ps.Publish(context.Background(), "orders", messaging.NewMessage("m1", []byte("a")), messaging.WithMetadata("env", "test"))).To(Succeed())
		Eventually(doneCh, 2*time.Second).Should(Receive())

		Expect(txMgr.Transactional(func() Error {
			Expect(ps.Publish(context.Background(), "orders", messaging.NewMessage("m2", []byte("b")), messaging.WithAfterCommit(), messaging.WithMetadata("env", "tx"))).To(Succeed())
			return nil
		})).To(Succeed())
		Eventually(doneCh, 2*time.Second).Should(Receive())

		mu.Lock()
		Expect(received).To(ConsistOf("m1:test", "m2:tx"))
		mu.Unlock()
		Expect(mwHits.Load()).To(BeNumerically(">=", 2))

		// Verify PoisonQueue is outside Retry: flaky handler runs twice and never hits DLQ
		Expect(ps2.Publish(context.Background(), "flaky", messaging.NewMessage("ok-on-retry", nil))).To(Succeed())
		Eventually(flakyAttempts.Load, 2*time.Second).Should(Equal(int32(2)))
		Consistently(dlqReceived.Load, 50*time.Millisecond).Should(Equal(int32(0)))

		// Verify Recoverer is inside Retry and PoisonQueue: panicking handler runs twice and hits DLQ
		Expect(ps2.Publish(context.Background(), "panicking", messaging.NewMessage("boom", nil))).To(Succeed())
		Eventually(panicAttempts.Load, 2*time.Second).Should(Equal(int32(2)))
		Eventually(dlqReceived.Load, 2*time.Second).Should(Equal(int32(1)))

		// Trigger regular terminal failure -> poison queue
		Expect(ps2.Publish(context.Background(), "failing", messaging.NewMessage("bad", []byte("x")))).To(Succeed())
		Eventually(dlqReceived.Load, 2*time.Second).Should(Equal(int32(2)))

		// Closing ps stops ps's subscriptions (and rejects further ps calls) without stopping ps2's subscriptions
		Expect(ps.Close()).To(Succeed())
		Expect(ps.Close()).To(Succeed()) // idempotent
		Expect(s1.Close()).To(Succeed()) // already closed by ps.Close() -> idempotent
		Expect(ps.Publish(context.Background(), "orders", messaging.NewMessage("closed", nil))).To(HaveOccurred())
		_, err = ps.Subscribe(context.Background(), "orders", func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())

		// ps2 is still alive and receiving on its active subscriptions
		Expect(ps2.Publish(context.Background(), "failing", messaging.NewMessage("still-live", nil))).To(Succeed())
		Eventually(dlqReceived.Load, 2*time.Second).Should(Equal(int32(3)))

		Expect(s2.Close()).To(Succeed())
		Expect(ps2.Close()).To(Succeed())

		// Resubscribing after ALL previous user handlers stopped stays on the same live router
		routerBefore := prov.Router()
		resubDone := make(chan string, 1)
		ps3, err := prov.Provide("default")
		Expect(err).NotTo(HaveOccurred())
		sResub, err := ps3.Subscribe(context.Background(), "after.empty", func(_ context.Context, m *messaging.Message) Error {
			resubDone <- m.ID
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(prov.Router()).To(BeIdenticalTo(routerBefore))
		Expect(router.ActiveSubscriptionCount(ps3.(*router.WatermillBrokerPubSub))).To(Equal(1))
		Expect(ps3.Publish(context.Background(), "after.empty", messaging.NewMessage("r1", nil))).To(Succeed())
		Eventually(resubDone, 2*time.Second).Should(Receive(Equal("r1")))
		Expect(sResub.Close()).To(Succeed())
		Expect(router.ActiveSubscriptionCount(ps3.(*router.WatermillBrokerPubSub))).To(Equal(0))
		Expect(router.InvokeKeepAliveHandler()).To(Succeed())

		// Concurrent subscriptions with independent contexts: canceling A does not stop B
		ctxA, cancelA := context.WithCancel(context.Background())
		ctxB, cancelB := context.WithCancel(context.Background())
		defer cancelB()
		bRecv := make(chan string, 2)
		var concAddWG sync.WaitGroup
		var subA, subB messaging.Subscription
		concAddWG.Go(func() {
			defer GinkgoRecover()
			var subErr Error
			subA, subErr = ps3.Subscribe(ctxA, "iso.a", func(context.Context, *messaging.Message) Error { return nil }, messaging.WithBroadcast())
			Expect(subErr).NotTo(HaveOccurred())
		})
		concAddWG.Go(func() {
			defer GinkgoRecover()
			var subErr Error
			subB, subErr = ps3.Subscribe(ctxB, "iso.b", func(_ context.Context, m *messaging.Message) Error {
				bRecv <- m.ID
				return nil
			}, messaging.WithBroadcast())
			Expect(subErr).NotTo(HaveOccurred())
		})
		concAddWG.Wait()
		cancelA()
		Expect(subA.Close()).To(Succeed())
		Expect(ps3.Publish(context.Background(), "iso.b", messaging.NewMessage("still-b", nil))).To(Succeed())
		Eventually(bRecv, 2*time.Second).Should(Receive(Equal("still-b")))
		Expect(subB.Close()).To(Succeed())

		// RouterSubscription.Close waits for in-flight callbacks to drain across repeated external callers
		inCallback := make(chan struct{})
		releaseCallback := make(chan struct{})
		var callbackDone atomic.Bool
		sDrain, err := ps3.Subscribe(context.Background(), "drain.topic", func(context.Context, *messaging.Message) Error {
			close(inCallback)
			<-releaseCallback
			callbackDone.Store(true)
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(ps3.Publish(context.Background(), "drain.topic", messaging.NewMessage("d1", nil))).To(Succeed())
		Eventually(inCallback, 2*time.Second).Should(BeClosed())
		closeDone1 := make(chan struct{})
		closeDone2 := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			Expect(sDrain.Close()).To(Succeed())
			close(closeDone1)
		}()
		go func() {
			defer GinkgoRecover()
			Expect(sDrain.Close()).To(Succeed())
			close(closeDone2)
		}()
		Consistently(closeDone1, 30*time.Millisecond).ShouldNot(BeClosed())
		Consistently(closeDone2, 30*time.Millisecond).ShouldNot(BeClosed())
		close(releaseCallback)
		Eventually(closeDone1, 2*time.Second).Should(BeClosed())
		Eventually(closeDone2, 2*time.Second).Should(BeClosed())
		Expect(callbackDone.Load()).To(BeTrue())

		// Self-close from inside a subscription callback does not deadlock, keeps the draining
		// subscription tracked on its broker handle until the callback exits, and makes both
		// direct Close() and broker-handle Close() wait for callback completion.
		psDrainHandle, err := prov.Provide("default")
		Expect(err).NotTo(HaveOccurred())
		var selfSub messaging.Subscription
		selfClosed := make(chan struct{})
		releaseSelf := make(chan struct{})
		var selfDone atomic.Bool
		selfSub, err = psDrainHandle.Subscribe(context.Background(), "self.close", func(context.Context, *messaging.Message) Error {
			Expect(selfSub.Close()).To(Succeed())
			close(selfClosed)
			<-releaseSelf
			selfDone.Store(true)
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(psDrainHandle.Publish(context.Background(), "self.close", messaging.NewMessage("sc1", nil))).To(Succeed())
		Eventually(selfClosed, 2*time.Second).Should(BeClosed())
		Expect(router.ActiveSubscriptionCount(psDrainHandle.(*router.WatermillBrokerPubSub))).To(Equal(1))
		handleCloseDone := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			Expect(psDrainHandle.Close()).To(Succeed())
			close(handleCloseDone)
		}()
		Consistently(handleCloseDone, 30*time.Millisecond).ShouldNot(BeClosed())
		close(releaseSelf)
		Eventually(handleCloseDone, 2*time.Second).Should(BeClosed())
		Expect(selfDone.Load()).To(BeTrue())
		Expect(router.ActiveSubscriptionCount(psDrainHandle.(*router.WatermillBrokerPubSub))).To(Equal(0))

		// Start when already started is a no-op
		Expect(prov.RouterManager().Start(context.Background())).To(Succeed())

		// Wait unblocks once Close is called
		waitDone := make(chan struct{})
		go func() {
			prov.RouterManager().Wait()
			close(waitDone)
		}()
		Expect(prov.Close()).To(Succeed())
		Expect(prov.Close()).To(Succeed())
		Eventually(waitDone, 2*time.Second).Should(BeClosed())
	})

	It("handles router and provider error paths thoroughly", func() {
		// Router construction error propagated in both RouterManager and Provider
		restoreRouter := router.SetCreateRouter(func(message.RouterConfig, watermill.LoggerAdapter) (*message.Router, error) {
			return nil, errors.New("router init failed")
		})
		_, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillRouterErrorName))

		_, err = router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "gochannel", Router: DefaultRouterConfig()},
			nil, nil, nil, nil, nil, nil,
		)
		restoreRouter()
		Expect(err).To(HaveOccurred())

		// PoisonQueue configured without publisher
		_, err = router.NewRouterManager(RouterConfig{
			Middlewares: MiddlewareConfig{PoisonQueueTopic: "dlq"},
		}, nil, nil, nil)
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillConfigErrorName))

		// PoisonQueue middleware constructor error
		restorePQ := router.SetCreatePoisonQueue(func(message.Publisher, string) (message.HandlerMiddleware, error) {
			return nil, errors.New("pq error")
		})
		_, err = router.NewRouterManager(RouterConfig{
			Middlewares: MiddlewareConfig{PoisonQueueTopic: "dlq"},
		}, nil, &stubPubSub{}, nil)
		restorePQ()
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillRouterErrorName))

		// Invalid PoisonQueue topic rejected by Watermill (empty check bypassed? No, Watermill checks nil pub/empty topic; test NewRouterManager valid + Wait before Start + AddSubscription validation)
		rm, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		rm.Wait() // Wait when not started returns immediately

		gc := gochannel.NewEngine(nil, OptionalEmpty[gochannel.GoChannelConfigOverride]())
		rawSub, err := gc.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(rawSub.Close()).To(Succeed()) }()

		_, err = rm.AddSubscription(context.Background(), "", rawSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		_, err = rm.AddSubscription(context.Background(), "t", nil, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		_, err = rm.AddSubscription(context.Background(), "t", rawSub, nil)
		Expect(err).To(HaveOccurred())

		// Start with nil ctx, then close, then Start/AddSubscription on closed router fail
		//nolint:staticcheck // Intentionally testing nil context fallback in Start
		Expect(rm.Start(nil)).To(Succeed())
		Expect(rm.Close()).To(Succeed())
		Expect(rm.Close()).To(Succeed())
		Expect(rm.Start(context.Background())).To(HaveOccurred())
		_, err = rm.AddSubscription(context.Background(), "t", rawSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())

		// Router Start when underlying Watermill router was already closed recreates a fresh router and succeeds
		rmPreClosed, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(rmPreClosed.Router().Close()).To(Succeed())
		Expect(rmPreClosed.Start(context.Background())).To(Succeed())
		Expect(rmPreClosed.Close()).To(Succeed())

		// Concurrent Start calls synchronize on the same startup attempt
		rmConc, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		var concWG sync.WaitGroup
		for range 4 {
			concWG.Go(func() {
				defer GinkgoRecover()
				Expect(rmConc.Start(context.Background())).To(Succeed())
			})
		}
		concWG.Wait()
		Expect(rmConc.Close()).To(Succeed())

		// Failed AddSubscription rolls back cleanly: subsequent AddSubscription and Close succeed
		failSub := &stubPubSub{subErr: errors.New("sub boom")}
		rmSubFail, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = rmSubFail.AddSubscription(context.Background(), "t", failSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		okSub, err := rmSubFail.AddSubscription(context.Background(), "t.ok", rawSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(okSub.Close()).To(Succeed())
		Expect(rmSubFail.Close()).To(Succeed())

		// Router recreation error when buildRouter fails after previous router closed
		rmRecreateErr, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(rmRecreateErr.Router().Close()).To(Succeed())
		restoreRecreate := router.SetCreateRouter(func(message.RouterConfig, watermill.LoggerAdapter) (*message.Router, error) {
			return nil, errors.New("recreate boom")
		})
		Expect(rmRecreateErr.Start(context.Background())).To(HaveOccurred())
		restoreRecreate()
		Expect(rmRecreateErr.Close()).To(Succeed())

		// Close with active subscription invokes preOpenedSubscriber.Close (also exercises nil ctx fallback)
		rmActiveClose, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		//nolint:staticcheck // Intentionally testing nil context fallback in AddSubscription
		_, err = rmActiveClose.AddSubscription(nil, "t.active", rawSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(rmActiveClose.Close()).To(Succeed())

		// AddSubscription when RouterManager closes concurrently during pre-Subscribe
		rmCloseMidSub, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		closeMidSub := &stubPubSub{
			onSub: func() {
				Expect(rmCloseMidSub.Close()).To(Succeed())
			},
		}
		_, err = rmCloseMidSub.AddSubscription(context.Background(), "t.midclose", closeMidSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())

		// AddSubscription when RunHandlers fails (e.g. subscriber decorator fails on router after Start)
		rmRunHandlersErr, err := router.NewRouterManager(RouterConfig{CloseTimeout: 20 * time.Millisecond}, nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(rmRunHandlersErr.Start(context.Background())).To(Succeed())
		rmRunHandlersErr.Router().AddSubscriberDecorators(func(message.Subscriber) (message.Subscriber, error) {
			return nil, errors.New("decorator boom")
		})
		_, err = rmRunHandlersErr.AddSubscription(context.Background(), "t.rhfail", rawSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(rmRunHandlersErr.Close()).To(HaveOccurred())

		// Start failing during router.Run hits done branch and alreadyExited path in Close
		rmStartErr, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		rmStartErr.Router().AddConsumerHandler("direct.fail", "t.direct", failSub, func(*message.Message) error { return nil })
		Expect(rmStartErr.Start(context.Background())).To(HaveOccurred())
		Expect(rmStartErr.Close()).To(Succeed())

		// Provider Close propagating router.Close error
		pRouterCloseErr, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: RouterConfig{CloseTimeout: 20 * time.Millisecond}},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: &stubPubSub{}, sub: &stubPubSub{}}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(pRouterCloseErr.RouterManager().Start(context.Background())).To(Succeed())
		pRouterCloseErr.Router().AddSubscriberDecorators(func(message.Subscriber) (message.Subscriber, error) {
			return nil, errors.New("router dec err")
		})
		bFail, err := pRouterCloseErr.Provide("stub")
		Expect(err).NotTo(HaveOccurred())
		_, err = bFail.Subscribe(context.Background(), "t.fail", nil)
		Expect(err).To(HaveOccurred())
		_, err = bFail.Subscribe(context.Background(), "t.fail", func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(pRouterCloseErr.Close()).To(HaveOccurred())

		// Handle closed concurrently while Subscribe is running cancels subCtx, cleans up subscription,
		// and blocks user callback delivery after handle Close.
		var bMidClose messaging.PubSub
		midCloseSub := &stubPubSub{
			onSub: func() {
				Expect(bMidClose.Close()).To(Succeed())
			},
		}
		pMidClose, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: DefaultRouterConfig()},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: &stubPubSub{}, sub: midCloseSub}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		bMidClose, err = pMidClose.Provide("stub")
		Expect(err).NotTo(HaveOccurred())
		_, err = bMidClose.Subscribe(context.Background(), "t.bmid", func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(pMidClose.Close()).To(Succeed())

		// Guarded callback Nacks closed-handle deliveries without invoking user callback or diverting to PoisonQueue,
		// even when BOTH Retry and PoisonQueue are enabled and the message context is canceled.
		var bGuard messaging.PubSub
		var guardCalls atomic.Int32
		var poisonPubCalls atomic.Int32
		poisonRecPub := &recordingPub{onPublish: func() { poisonPubCalls.Add(1) }}
		emitMsg := message.NewMessage("emit-1", []byte("x"))
		emitSub := &emittingSub{
			msg: emitMsg,
			onFirstDeliver: func() {
				Expect(bGuard.Close()).To(Succeed())
			},
		}
		pGuard, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{
				Primary: "stub",
				Router: RouterConfig{
					CloseTimeout: 2 * time.Second,
					Middlewares: MiddlewareConfig{
						PoisonQueueTopic: "dlq.guard",
						Retry: RetryMiddlewareConfig{
							MaxRetries:      2,
							InitialInterval: 5 * time.Millisecond,
							MaxInterval:     10 * time.Millisecond,
							Multiplier:      1.0,
						},
					},
				},
			},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: poisonRecPub, sub: emitSub}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		bGuard, err = pGuard.Provide("stub")
		Expect(err).NotTo(HaveOccurred())
		_, err = bGuard.Subscribe(context.Background(), "t.guard", func(context.Context, *messaging.Message) Error {
			guardCalls.Add(1)
			return nil
		})
		Expect(err).To(HaveOccurred())
		Eventually(emitMsg.Nacked(), 2*time.Second).Should(BeClosed())
		Expect(guardCalls.Load()).To(Equal(int32(0)))
		Expect(poisonPubCalls.Load()).To(Equal(int32(0)))

		// Also verify context.Canceled returned directly by Retry skips PoisonQueue and Nacks
		canceledMsg := message.NewMessage("canceled-1", []byte("y"))
		canceledCtx, cancelFn := context.WithCancel(context.Background())
		cancelFn()
		canceledMsg.SetContext(canceledCtx)
		canceledEmit := &emittingSub{msg: canceledMsg}
		pCanceled, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{
				Primary: "stub",
				Router: RouterConfig{
					CloseTimeout: 2 * time.Second,
					Middlewares: MiddlewareConfig{
						PoisonQueueTopic: "dlq.guard",
						Retry: RetryMiddlewareConfig{
							MaxRetries:      1,
							InitialInterval: 5 * time.Millisecond,
							MaxInterval:     10 * time.Millisecond,
							Multiplier:      1.0,
						},
					},
				},
			},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: poisonRecPub, sub: canceledEmit}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		bCanceled, err := pCanceled.Provide("stub")
		Expect(err).NotTo(HaveOccurred())
		sCanceled, err := bCanceled.Subscribe(context.Background(), "t.canceled", func(context.Context, *messaging.Message) Error {
			return nil
		})
		Expect(err).NotTo(HaveOccurred())
		Eventually(canceledMsg.Nacked(), 2*time.Second).Should(BeClosed())
		Expect(poisonPubCalls.Load()).To(Equal(int32(0)))
		Expect(sCanceled.Close()).To(Succeed())
		Expect(pCanceled.Close()).To(Succeed())
		Expect(pGuard.Close()).To(Succeed())

		// WatermillAccess Subscriber forwards SubscribeInitialize and propagates underlying Subscribe errors
		initSub := &initStubPubSub{subErr: errors.New("access sub err")}
		pInit, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: DefaultRouterConfig()},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: initSub, sub: initSub}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		accSub, err := pInit.Access().Subscriber("stub")
		Expect(err).NotTo(HaveOccurred())
		Expect(accSub.(message.SubscribeInitializer).SubscribeInitialize("init.topic")).To(Succeed())
		Expect(initSub.initTopic).To(Equal("init.topic"))
		_, accSubErr := accSub.Subscribe(context.Background(), "init.topic")
		Expect(accSubErr).To(HaveOccurred())
		Expect(accSub.Close()).To(Succeed())
		Expect(pInit.Close()).To(Succeed())

		// Nil ProviderConfig defaults cleanly
		pNilCfg, err := router.NewWatermillMessagingProvider(nil, nil, nil, nil, nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(pNilCfg.Close()).To(Succeed())

		// Provider error paths: poisonQueue with unknown primary driver
		_, err = router.NewWatermillMessagingProvider(
			&router.ProviderConfig{
				Primary: "missing",
				Router:  RouterConfig{Middlewares: MiddlewareConfig{PoisonQueueTopic: "dlq"}},
			},
			nil, nil, nil, nil, nil, nil,
		)
		Expect(err).To(HaveOccurred())

		// Engine returning pub/sub errors and decorator errors and publish/close errors
		pubErrStub := &stubPubSub{pubErr: errors.New("pub failed"), closeErr: errors.New("close failed")}
		subCloseErrStub := &stubPubSub{closeErr: errors.New("sub close failed")}
		errEngine := &stubEngine{pub: pubErrStub, sub: subCloseErrStub}

		p1, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: DefaultRouterConfig()},
			map[string]WatermillDriverEngine{"stub": errEngine},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())

		_, err = p1.Provide("unknown")
		Expect(err).To(HaveOccurred())
		_, err = p1.Access().Publisher("unknown")
		Expect(err).To(HaveOccurred())
		_, err = p1.Access().Subscriber("unknown")
		Expect(err).To(HaveOccurred())

		broker, err := p1.Provide("stub")
		Expect(err).NotTo(HaveOccurred())
		Expect(broker.Publish(context.Background(), "t", nil)).To(HaveOccurred())
		Expect(broker.PublishBatch(context.Background(), "", nil)).To(HaveOccurred())
		Expect(broker.PublishBatch(context.Background(), "t", []*messaging.Message{nil})).To(HaveOccurred())
		Expect(broker.Publish(context.Background(), "t", messaging.NewMessage("1", nil))).To(HaveOccurred())
		_, err = broker.Subscribe(context.Background(), "t", func(context.Context, *messaging.Message) Error { return nil }, messaging.WithBroadcast(), messaging.WithConsumerGroup("bad"))
		Expect(err).To(HaveOccurred())

		// Obtain raw subscriber & publisher so Close exercises both sub and pub close error paths
		_, err = p1.Access().Subscriber("stub")
		Expect(err).NotTo(HaveOccurred())
		// Cached subscriber hit
		_, err = p1.Access().Subscriber("stub")
		Expect(err).NotTo(HaveOccurred())
		Expect(p1.Close()).To(HaveOccurred())

		// Closed provider rejections
		_, err = p1.Provide("stub")
		Expect(err).To(HaveOccurred())
		_, err = p1.Access().Publisher("stub")
		Expect(err).To(HaveOccurred())
		_, err = p1.Access().Subscriber("stub")
		Expect(err).To(HaveOccurred())
		Expect(broker.Publish(context.Background(), "t", messaging.NewMessage("1", nil))).To(HaveOccurred())
		_, err = broker.Subscribe(context.Background(), "t", func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())

		// Publisher-only close error (separate pub & sub where sub closes cleanly and pub fails)
		pubOnlyCloseErr := &stubPubSub{closeErr: errors.New("pub close err")}
		cleanSub := &stubPubSub{}
		pPubClose, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: DefaultRouterConfig()},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: pubOnlyCloseErr, sub: cleanSub}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		_, err = pPubClose.Access().Publisher("stub")
		Expect(err).NotTo(HaveOccurred())
		_, err = pPubClose.Access().Subscriber("stub")
		Expect(err).NotTo(HaveOccurred())
		Expect(pPubClose.Close()).To(HaveOccurred())

		// Shared pub+sub deduplicated across multiple subscriber cache keys in Close
		shared := &stubPubSub{}
		pShared, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: DefaultRouterConfig()},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: shared, sub: shared}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		_, err = pShared.Access().Publisher("stub")
		Expect(err).NotTo(HaveOccurred())
		_, err = pShared.Access().Subscriber("stub", messaging.WithConsumerGroup("g1"))
		Expect(err).NotTo(HaveOccurred())
		_, err = pShared.Access().Subscriber("stub", messaging.WithConsumerGroup("g2"))
		Expect(err).NotTo(HaveOccurred())
		Expect(pShared.Close()).To(Succeed())

		// Engine Publisher / Subscriber errors
		failEng := &stubEngine{
			pubErr: NewWatermillError(WatermillDriverErrorName, "eng pub err"),
			subErr: NewWatermillError(WatermillDriverErrorName, "eng sub err"),
		}
		pEngFail, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "fail", Router: DefaultRouterConfig()},
			map[string]WatermillDriverEngine{"fail": failEng},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		_, err = pEngFail.Access().Publisher("fail")
		Expect(err).To(HaveOccurred())
		_, err = pEngFail.Access().Subscriber("fail")
		Expect(err).To(HaveOccurred())
		Expect(pEngFail.Close()).To(Succeed())

		// Decorator errors
		pDecFail, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: DefaultRouterConfig()},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: &stubPubSub{}, sub: &stubPubSub{}}},
			nil,
			[]WatermillPublisherDecorator{&pubDecorator{err: NewWatermillError(WatermillErrorName, "pdec err")}},
			[]WatermillSubscriberDecorator{&subDecorator{err: NewWatermillError(WatermillErrorName, "sdec err")}},
			nil,
			nil,
		)
		Expect(err).NotTo(HaveOccurred())
		_, err = pDecFail.Access().Publisher("stub")
		Expect(err).To(HaveOccurred())
		_, err = pDecFail.Access().Subscriber("stub")
		Expect(err).To(HaveOccurred())
		Expect(pDecFail.Close()).To(Succeed())
	})
})
