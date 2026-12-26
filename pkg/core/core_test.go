package core_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestCore(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Core Suite")
}

type ctxKey string

type stubLogging struct {
	Logging
	entries []string
}

func (l *stubLogging) Trace(msg string, _ ...any) { l.entries = append(l.entries, "TRACE:"+msg) }
func (l *stubLogging) Debug(msg string, _ ...any) { l.entries = append(l.entries, "DEBUG:"+msg) }
func (l *stubLogging) Info(msg string, _ ...any)  { l.entries = append(l.entries, "INFO:"+msg) }
func (l *stubLogging) Error(msg string, _ ...any) { l.entries = append(l.entries, "ERROR:"+msg) }

type defaultWatermillBeam struct {
	Component
	WatermillBroker
}

type namedWatermillBeam struct {
	Component
	WatermillBroker `Name:"orders"`
}

type emptyNameWatermillBeam struct {
	Component
	WatermillBroker `Name:""`
}

type badTagWatermillBeam struct {
	Component
	WatermillBroker `Unknown:"x"`
}

var _ = Describe("Watermill Core", func() {
	It("creates default and named Watermill errors and router config", func() {
		e1 := NewWatermillError("", "msg", "k", "v")
		Expect(e1.Name()).To(Equal(WatermillErrorName))

		e2 := NewWatermillError(WatermillConfigErrorName, "cfg")
		Expect(e2.Name()).To(Equal(WatermillConfigErrorName))

		root := errors.New("root")
		e3 := NewWatermillWrappedError("", root)
		Expect(e3.Name()).To(Equal(WatermillErrorName))
		Expect(errors.Is(e3, root)).To(BeTrue())

		e4 := NewWatermillWrappedError(WatermillDriverErrorName, root)
		Expect(e4.Name()).To(Equal(WatermillDriverErrorName))

		def := DefaultRouterConfig()
		Expect(def.Middlewares.Recoverer).To(BeTrue())
		Expect(def.Middlewares.CorrelationID).To(BeTrue())
	})

	It("evaluates WatermillBroker derived BeamAttribute and parent Broker attribute", func() {
		b1 := NewBeamFor(&defaultWatermillBeam{})
		Expect(b1.Attributes()[WatermillBrokerAttributeName]).To(Equal("primary"))
		Expect(b1.Attributes()[messaging.BrokerAttributeName]).To(Equal("rays.watermill.primary"))

		b2 := NewBeamFor(&namedWatermillBeam{})
		Expect(b2.Attributes()[WatermillBrokerAttributeName]).To(Equal("orders"))
		Expect(b2.Attributes()[messaging.BrokerAttributeName]).To(Equal("rays.watermill.orders"))

		b3 := NewBeamFor(&emptyNameWatermillBeam{})
		Expect(b3.Attributes()[WatermillBrokerAttributeName]).To(Equal("primary"))

		builder, err := NewBeamBuilder(&badTagWatermillBeam{})
		Expect(err).NotTo(HaveOccurred())
		_, err = builder.Build()
		Expect(err).To(HaveOccurred())
	})

	It("bridges Rays Logging to watermill.LoggerAdapter", func() {
		nilAdapter := NewRaysLoggerAdapter(nil)
		nilAdapter.Error("e", errors.New("x"), nil)
		nilAdapter.Info("i", nil)
		nilAdapter.Debug("d", nil)
		nilAdapter.Trace("t", nil)

		stub := &stubLogging{}
		adapter := NewRaysLoggerAdapter(stub)
		adapter.Info("plain", nil)
		child := adapter.With(watermill.LogFields{"b": 2, "a": 1})
		child.Error("err-msg", errors.New("boom"), watermill.LogFields{"c": 3})
		child.Error("err-nil", nil, nil)
		child.Info("info-msg", watermill.LogFields{"k": "v"})
		child.Debug("debug-msg", nil)
		child.Trace("trace-msg", nil)

		Expect(stub.entries).To(Equal([]string{
			"INFO:plain",
			"ERROR:err-msg",
			"ERROR:err-nil",
			"INFO:info-msg",
			"DEBUG:debug-msg",
			"TRACE:trace-msg",
		}))
	})

	It("converts messages losslessly between Rays and Watermill", func() {
		Expect(ToWatermillMessage(nil)).To(BeNil())
		Expect(FromWatermillMessage(nil)).To(BeNil())

		ctx := context.WithValue(context.Background(), ctxKey("k"), "v")
		rm := messaging.NewMessage("id-1", []byte("payload"))
		rm.Metadata.Set("h1", "v1")
		rm.SetContext(ctx)

		wm := ToWatermillMessage(rm)
		Expect(wm.UUID).To(Equal("id-1"))
		Expect([]byte(wm.Payload)).To(Equal([]byte("payload")))
		Expect(wm.Metadata.Get("h1")).To(Equal("v1"))
		Expect(wm.Context()).To(Equal(ctx))

		back := FromWatermillMessage(wm)
		Expect(back.ID).To(Equal("id-1"))
		Expect(back.Payload).To(Equal([]byte("payload")))
		Expect(back.Metadata.Get("h1")).To(Equal("v1"))
		Expect(back.Context()).To(Equal(ctx))

		emptyWM := ToWatermillMessage(&messaging.Message{ID: "empty"})
		Expect(emptyWM.Payload).To(BeNil())
		emptyRM := FromWatermillMessage(&message.Message{UUID: "empty"})
		Expect(emptyRM.Payload).To(BeNil())
	})
})
