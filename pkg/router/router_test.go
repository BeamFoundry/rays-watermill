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
}

func (s *stubPubSub) Publish(_ string, _ ...*message.Message) error {
	return s.pubErr
}

func (s *stubPubSub) Subscribe(_ context.Context, _ string) (<-chan *message.Message, error) {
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
		rawSub, err := access.Subscriber("gochannel:primary", messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(rawSub).NotTo(BeNil())
		_, err = access.Subscriber("default", messaging.WithBroadcast(), messaging.WithConsumerGroup("bad"))
		Expect(err).To(HaveOccurred())

		ps, err := prov.Provide("default")
		Expect(err).NotTo(HaveOccurred())
		// Cached reuse
		ps2, err := prov.Provide("gochannel:primary")
		Expect(err).NotTo(HaveOccurred())
		Expect(ps2).To(BeIdenticalTo(ps))

		pub, err := prov.Publisher("gochannel")
		Expect(err).NotTo(HaveOccurred())
		Expect(pub).To(BeIdenticalTo(ps))
		sub, err := prov.Subscriber("gochannel:")
		Expect(err).NotTo(HaveOccurred())
		Expect(sub).To(BeIdenticalTo(ps))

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
		s2, err := ps.Subscribe(nil, "dlq.topic", func(_ context.Context, _ *messaging.Message) Error {
			dlqReceived.Add(1)
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())

		// Third subscription always fails -> retried once -> routed to poison queue
		_, err = ps.Subscribe(context.Background(), "failing", func(_ context.Context, _ *messaging.Message) Error {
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

		// Trigger poison queue
		Expect(ps.Publish(context.Background(), "failing", messaging.NewMessage("bad", []byte("x")))).To(Succeed())
		Eventually(dlqReceived.Load, 2*time.Second).Should(BeNumerically(">=", 1))

		// Close individual subscriptions (idempotent) and broker handle Close (no-op)
		Expect(s1.Close()).To(Succeed())
		Expect(s1.Close()).To(Succeed())
		Expect(s2.Close()).To(Succeed())
		Expect(ps.Close()).To(Succeed())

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

		// Router Start when underlying Watermill router was already closed returns nil via done branch
		rmPreClosed, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(rmPreClosed.Router().Close()).To(Succeed())
		Expect(rmPreClosed.Start(context.Background())).To(Succeed())
		Expect(rmPreClosed.Close()).To(Succeed())

		// Router Start failing when subscriber Subscribe fails inside router.Run
		failSub := &stubPubSub{subErr: errors.New("sub boom")}
		rmSubFail, err := router.NewRouterManager(DefaultRouterConfig(), nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = rmSubFail.AddSubscription(context.Background(), "t", failSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(rmSubFail.Close()).To(Succeed())

		// Dynamic AddSubscription failing when router is already running and subscriber Subscribe fails
		rmDynFail, err := router.NewRouterManager(RouterConfig{CloseTimeout: 20 * time.Millisecond}, nil, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(rmDynFail.Start(context.Background())).To(Succeed())
		_, err = rmDynFail.AddSubscription(context.Background(), "t", failSub, func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(rmDynFail.Close()).To(HaveOccurred())

		// Provider Close propagating router Close error
		pRouterCloseErr, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: RouterConfig{CloseTimeout: 20 * time.Millisecond}},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: &stubPubSub{}, sub: failSub}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(pRouterCloseErr.RouterManager().Start(context.Background())).To(Succeed())
		bFail, err := pRouterCloseErr.Provide("stub")
		Expect(err).NotTo(HaveOccurred())
		_, err = bFail.Subscribe(context.Background(), "t", func(context.Context, *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(pRouterCloseErr.Close()).To(HaveOccurred())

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

		// Shared pub+sub deduplicated in Close
		shared := &stubPubSub{}
		pShared, err := router.NewWatermillMessagingProvider(
			&router.ProviderConfig{Primary: "stub", Router: DefaultRouterConfig()},
			map[string]WatermillDriverEngine{"stub": &stubEngine{pub: shared, sub: shared}},
			nil, nil, nil, nil, nil,
		)
		Expect(err).NotTo(HaveOccurred())
		_, err = pShared.Access().Publisher("stub")
		Expect(err).NotTo(HaveOccurred())
		_, err = pShared.Access().Subscriber("stub")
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
