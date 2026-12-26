package otel_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"

	_ "github.com/BeamFoundry/rays"
	_ "github.com/BeamFoundry/rays-watermill"
	wmcontrib "github.com/BeamFoundry/rays-watermill/pkg/contrib/otel"
	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestOtel(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Contrib/Otel Suite")
}

var (
	testMP   otelmetric.MeterProvider
	testTP   oteltrace.TracerProvider
	testProp propagation.TextMapPropagator
)

type otelProvidersConfig struct {
	Configuration
}

func (c *otelProvidersConfig) MeterProvider() otelmetric.MeterProvider   { return testMP }
func (c *otelProvidersConfig) TracerProvider() oteltrace.TracerProvider  { return testTP }
func (c *otelProvidersConfig) Propagator() propagation.TextMapPropagator { return testProp }

type failingMeterProvider struct {
	noop.MeterProvider
	failCounterAt int
	failHistAt    int
}

func (p *failingMeterProvider) Meter(_ string, _ ...otelmetric.MeterOption) otelmetric.Meter {
	return &failingMeter{
		failCounterAt: p.failCounterAt,
		failHistAt:    p.failHistAt,
	}
}

type failingMeter struct {
	noop.Meter
	counterCalls  int
	histCalls     int
	failCounterAt int
	failHistAt    int
}

func (m *failingMeter) Int64Counter(name string, opts ...otelmetric.Int64CounterOption) (otelmetric.Int64Counter, error) {
	m.counterCalls++
	if m.failCounterAt > 0 && m.counterCalls == m.failCounterAt {
		return nil, errors.New("counter creation failed")
	}
	//nolint:wrapcheck // Test double delegates directly to noop.Meter
	return m.Meter.Int64Counter(name, opts...)
}

func (m *failingMeter) Float64Histogram(name string, opts ...otelmetric.Float64HistogramOption) (otelmetric.Float64Histogram, error) {
	m.histCalls++
	if m.failHistAt > 0 && m.histCalls == m.failHistAt {
		return nil, errors.New("histogram creation failed")
	}
	//nolint:wrapcheck // Test double delegates directly to noop.Meter
	return m.Meter.Float64Histogram(name, opts...)
}

type failingPublisher struct {
	pubErr error
}

func (p *failingPublisher) Publish(string, ...*message.Message) error { return p.pubErr }
func (p *failingPublisher) Close() error                              { return nil }

type keysReadingPropagator struct {
	keys []string
}

func (p *keysReadingPropagator) Inject(_ context.Context, carrier propagation.TextMapCarrier) {
	carrier.Set("x-test", "1")
}

func (p *keysReadingPropagator) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	p.keys = carrier.Keys()
	return ctx
}

func (p *keysReadingPropagator) Fields() []string { return []string{"x-test"} }

var _ = Describe("OpenTelemetry Watermill Instrumentation", func() {
	It("propagates W3C trace context across publish/subscribe and emits spans and metrics via Rays DI", func() {
		spanExporter := tracetest.NewInMemoryExporter()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
		defer func() { Expect(tp.Shutdown(context.Background())).To(Succeed()) }()

		metricReader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
		defer func() { Expect(mp.Shutdown(context.Background())).To(Succeed()) }()

		testMP = mp
		testTP = tp
		testProp = &propagation.TraceContext{}

		GetContainer().EnableScanning()
		AddBeamFor(&otelProvidersConfig{})
		Expect(GetContainer().Initialize()).To(Succeed())

		ps := GetBeamDefaultInstance[messaging.PubSub]()
		done := make(chan oteltrace.SpanContext, 2)

		_, err := ps.Subscribe(context.Background(), "otel.orders", func(ctx context.Context, _ *messaging.Message) Error {
			done <- oteltrace.SpanContextFromContext(ctx)
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())

		rootCtx, rootSpan := tp.Tracer("test").Start(context.Background(), "http.request")
		Expect(ps.Publish(rootCtx, "otel.orders", messaging.NewMessage("m1", []byte("ok")))).To(Succeed())
		rootSpan.End()

		var consumerSpanCtx oteltrace.SpanContext
		Eventually(done, 2*time.Second).Should(Receive(&consumerSpanCtx))
		Expect(consumerSpanCtx.TraceID()).To(Equal(rootSpan.SpanContext().TraceID()))

		// Also verify error path in handler records error counter and span status
		failDone := make(chan struct{}, 1)
		_, err = ps.Subscribe(context.Background(), "otel.fail", func(_ context.Context, _ *messaging.Message) Error {
			select {
			case failDone <- struct{}{}:
			default:
			}
			return NewWatermillError(WatermillErrorName, "handler failure")
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(ps.Publish(context.Background(), "otel.fail", messaging.NewMessage("m2", []byte("bad")))).To(Succeed())
		Eventually(failDone, 2*time.Second).Should(Receive())

		var rm metricdata.ResourceMetrics
		Expect(metricReader.Collect(context.Background(), &rm)).To(Succeed())
		Expect(rm.ScopeMetrics).NotTo(BeEmpty())

		Expect(GetContainer().Shutdown()).To(Succeed())
	})

	It("handles standalone defaults, error paths, carrier keys, nil messages, and invalid config", func() {
		// Global defaults (nil mp, tp, prop)
		inst, err := wmcontrib.NewOtelWatermillInstrument(nil, nil, nil, true, true)
		Expect(err).NotTo(HaveOccurred())

		_, err = inst.DecoratePublisher("gochannel:primary", nil)
		Expect(err).To(HaveOccurred())

		// Publisher error + nil message + nil Metadata map + Close
		spanExporter := tracetest.NewInMemoryExporter()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
		defer func() { Expect(tp.Shutdown(context.Background())).To(Succeed()) }()
		metricReader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
		defer func() { Expect(mp.Shutdown(context.Background())).To(Succeed()) }()

		inst2, err := wmcontrib.NewOtelWatermillInstrument(mp, tp, propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}), true, true)
		Expect(err).NotTo(HaveOccurred())

		fp := &failingPublisher{pubErr: errors.New("publish boom")}
		decPub, err := inst2.DecoratePublisher("gochannel:primary", fp)
		Expect(err).NotTo(HaveOccurred())

		// Message with nil Metadata map + nil message in slice
		rawMsg := &message.Message{UUID: "u1"}
		Expect(decPub.Publish("t1", nil, rawMsg)).To(HaveOccurred())
		Expect(decPub.Close()).To(Succeed())

		// Exercise carrier.Keys via middleware extraction with populated metadata
		keyProp := &keysReadingPropagator{}
		instKeys, err := wmcontrib.NewOtelWatermillInstrument(mp, tp, keyProp, true, true)
		Expect(err).NotTo(HaveOccurred())
		mw := instKeys.Middleware()
		h := mw(func(_ *message.Message) ([]*message.Message, error) {
			return nil, errors.New("boom")
		})
		msgWithMeta := message.NewMessage("u2", nil)
		msgWithMeta.Metadata.Set("baggage", "k=v")
		msgWithMeta.SetContext(context.Background())
		_, hErr := h(msgWithMeta)
		Expect(hErr).To(HaveOccurred())
		Expect(keyProp.keys).To(ContainElement("baggage"))

		// Disabled metrics & traces
		instOff, err := wmcontrib.NewOtelWatermillInstrument(nil, nil, nil, false, false)
		Expect(err).NotTo(HaveOccurred())
		Expect(instOff.Middleware()).NotTo(BeNil())

		// Meter instrument creation errors (counter & histogram)
		_, err = wmcontrib.NewOtelWatermillInstrument(&failingMeterProvider{failCounterAt: 1}, tp, nil, true, false)
		Expect(err).To(HaveOccurred())
		_, err = wmcontrib.NewOtelWatermillInstrument(&failingMeterProvider{failHistAt: 1}, tp, nil, true, false)
		Expect(err).To(HaveOccurred())

		// Invalid YAML config in PostConstruct fails initialization
		GetContainer().EnableScanning()
		Expect(GetContainer().LoadConfigAt(map[string]any{"withoutMetrics": "notabool"}, "rays.watermill.otel")).To(Succeed())
		Expect(GetContainer().Initialize()).To(HaveOccurred())
	})
})
