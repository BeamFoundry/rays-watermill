package autoconfig_test

import (
	"context"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	_ "github.com/BeamFoundry/rays"
	"github.com/BeamFoundry/rays-watermill/internal/autoconfig"
	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	_ "github.com/BeamFoundry/rays-watermill/pkg/drivers/gochannel"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestAutoconfig(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Internal/Autoconfig Suite")
}

type orderEvent struct {
	ID string `json:"id"`
}

type demoMessagingService struct {
	Service
	messaging.MessagingRefs

	pubsub   messaging.PubSub `@:"Inject"`
	access   WatermillAccess  `@:"Inject"`
	received chan string
	orders   messaging.TopicRef[*orderEvent] `@:"Topic{name=orders.created,afterCommit=true}"`
}

func (s *demoMessagingService) PostConstruct() Error {
	s.received = make(chan string, 4)
	return nil
}

func (s *demoMessagingService) OnOrderCreated(
	_ struct {
		messaging.MessageListener `Topic:"orders.created" Broadcast:"true"`
	},
	evt *orderEvent,
) Error {
	s.received <- evt.ID
	return nil
}

var _ = Describe("Watermill Autoconfig", func() {
	It("wires MessagingProvider, Primary PubSub, WatermillAccess, MessageListener, MessagingRefs, Runner, and PreDestroy", func() {
		GetContainer().EnableScanning()
		AddBeamFor(&demoMessagingService{})
		Expect(GetContainer().Initialize()).To(Succeed())

		svc := GetBeamDefaultInstance[*demoMessagingService]()
		Expect(svc.pubsub).NotTo(BeNil())
		Expect(svc.access.Router()).NotTo(BeNil())

		txMgr := GetBeamDefaultInstance[TransactionManager]()
		Expect(txMgr.Transactional(func() Error {
			return svc.orders.Publish(context.Background(), &orderEvent{ID: "ord-42"})
		})).To(Succeed())

		Eventually(svc.received, 2*time.Second).Should(Receive(Equal("ord-42")))

		// Exercise WatermillRouterRunner.Run and graceful Shutdown
		runner := GetBeamDefaultInstance[*autoconfig.WatermillRouterRunner]()
		var wg sync.WaitGroup
		runner.Run(&wg)

		Expect(GetContainer().Shutdown()).To(Succeed())
		wg.Wait()
	})

	It("handles ToProviderConfig nil receiver, zero defaults, and disabled/empty hooks", func() {
		var nilProps *autoconfig.WatermillConfigurationProperties
		cfg := nilProps.ToProviderConfig()
		Expect(cfg.Primary).To(Equal("gochannel"))

		zeroProps := &autoconfig.WatermillConfigurationProperties{}
		cfg2 := zeroProps.ToProviderConfig()
		Expect(cfg2.Router.CloseTimeout).To(Equal(30 * time.Second))

		// Empty runner and lifecycle hook when provider is absent
		emptyRunner := &autoconfig.WatermillRouterRunner{}
		var wg sync.WaitGroup
		emptyRunner.Run(&wg)
		wg.Wait()

		emptyHook := &autoconfig.WatermillLifecycleHook{}
		Expect(emptyHook.PreDestroy()).To(Succeed())

		// Runner logging Start error when provider is already closed
		GetContainer().EnableScanning()
		Expect(GetContainer().Initialize()).To(Succeed())
		prov := GetBeamDefaultInstance[messaging.MessagingProvider]()
		Expect(prov.Close()).To(Succeed())
		runner := GetBeamDefaultInstance[*autoconfig.WatermillRouterRunner]()
		runner.Run(&wg)
		wg.Wait()
	})
})
