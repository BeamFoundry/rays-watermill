package rayswatermill_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	_ "github.com/BeamFoundry/rays"
	_ "github.com/BeamFoundry/rays-watermill"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestRaysWatermill(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Rays Watermill Root Suite")
}

var _ = Describe("Blank-Import Entrypoint", func() {
	It("auto-configures gochannel as the default MessagingProvider", func() {
		GetContainer().EnableScanning()
		Expect(GetContainer().Initialize()).To(Succeed())

		prov := GetBeamDefaultInstance[messaging.MessagingProvider]()
		Expect(prov).NotTo(BeNil())
		Expect(GetContainer().Shutdown()).To(Succeed())
	})
})
