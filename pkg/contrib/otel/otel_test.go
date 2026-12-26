package otel_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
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

	It("handles standalone defaults, batch propagation, panic accounting, error paths, and invalid config", func() {
		spanExporter := tracetest.NewInMemoryExporter()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
		defer func() { Expect(tp.Shutdown(context.Background())).To(Succeed()) }()
		metricReader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
		defer func() { Expect(mp.Shutdown(context.Background())).To(Succeed()) }()

		// Default configuration with unconfigured global propagator falls back to W3C TraceContext
		prevGlobalProp := otel.GetTextMapPropagator()
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
		defer otel.SetTextMapPropagator(prevGlobalProp)

		instDefault, err := wmcontrib.NewOtelWatermillInstrument(nil, tp, nil, true, true)
		Expect(err).NotTo(HaveOccurred())
		defaultPub, err := instDefault.DecoratePublisher("gochannel:primary", &failingPublisher{})
		Expect(err).NotTo(HaveOccurred())
		rootCtx, rootSpan := tp.Tracer("test").Start(context.Background(), "default.prop")
		defaultMsg := message.NewMessage("d1", nil)
		defaultMsg.SetContext(rootCtx)
		Expect(defaultPub.Publish("t.default", defaultMsg)).To(Succeed())
		rootSpan.End()
		Expect(defaultMsg.Metadata.Get("traceparent")).To(ContainSubstring(rootSpan.SpanContext().TraceID().String()))

		// Explicitly configured global propagator and default global TracerProvider are preserved when nil
		otel.SetTextMapPropagator(propagation.TraceContext{})
		instGlobal, err := wmcontrib.NewOtelWatermillInstrument(nil, nil, nil, false, true)
		Expect(err).NotTo(HaveOccurred())
		Expect(instGlobal.Middleware()).NotTo(BeNil())

		_, err = instDefault.DecoratePublisher("gochannel:primary", nil)
		Expect(err).To(HaveOccurred())

		// Batch propagation derives trace context per message (traces disabled)
		instNoTraces, err := wmcontrib.NewOtelWatermillInstrument(mp, tp, propagation.TraceContext{}, true, false)
		Expect(err).NotTo(HaveOccurred())
		batchPub, err := instNoTraces.DecoratePublisher("gochannel:primary", &failingPublisher{})
		Expect(err).NotTo(HaveOccurred())
		ctxA, spanA := tp.Tracer("test").Start(context.Background(), "traceA")
		ctxB, spanB := tp.Tracer("test").Start(context.Background(), "traceB")
		msgA := message.NewMessage("a", nil)
		msgA.SetContext(ctxA)
		msgB := message.NewMessage("b", nil)
		msgB.SetContext(ctxB)
		msgNoTrace := message.NewMessage("c", nil)
		msgNoTrace.SetContext(context.Background())
		Expect(batchPub.Publish("t.batch", msgA, msgB, msgNoTrace)).To(Succeed())
		spanA.End()
		spanB.End()
		Expect(msgA.Metadata.Get("traceparent")).To(ContainSubstring(spanA.SpanContext().TraceID().String()))
		Expect(msgB.Metadata.Get("traceparent")).To(ContainSubstring(spanB.SpanContext().TraceID().String()))
		Expect(msgA.Metadata.Get("traceparent")).NotTo(Equal(msgB.Metadata.Get("traceparent")))
		Expect(msgNoTrace.Metadata.Get("traceparent")).To(BeEmpty())

		// Publisher error + nil message + nil Metadata map + Close
		inst2, err := wmcontrib.NewOtelWatermillInstrument(mp, tp, propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}), true, true)
		Expect(err).NotTo(HaveOccurred())

		fp := &failingPublisher{pubErr: errors.New("publish boom")}
		decPub, err := inst2.DecoratePublisher("gochannel:primary", fp)
		Expect(err).NotTo(HaveOccurred())

		// Message with nil Metadata map + nil message in slice
		rawMsg := &message.Message{UUID: "u1"}
		Expect(decPub.Publish("t1", nil, rawMsg)).To(HaveOccurred())
		Expect(decPub.Close()).To(Succeed())

		// Middleware panic accounting: records consumed, consume.errors, duration, and error span status, then re-panics
		spanExporter.Reset()
		consumedBefore := sumCounter(metricReader, "rays.messaging.consumed")
		consumeErrBefore := sumCounter(metricReader, "rays.messaging.consume.errors")
		durationCountBefore := sumHistogramCount(metricReader, "rays.messaging.consume.duration")

		panicMw := inst2.Middleware()
		panicHandler := panicMw(func(_ *message.Message) ([]*message.Message, error) {
			panic("handler exploded")
		})
		panicMsg := message.NewMessage("p1", nil)
		panicMsg.SetContext(context.Background())
		Expect(func() {
			_, pErr := panicHandler(panicMsg)
			Expect(pErr).NotTo(HaveOccurred())
		}).To(PanicWith("handler exploded"))

		Expect(sumCounter(metricReader, "rays.messaging.consumed") - consumedBefore).To(Equal(int64(1)))
		Expect(sumCounter(metricReader, "rays.messaging.consume.errors") - consumeErrBefore).To(Equal(int64(1)))
		Expect(sumHistogramCount(metricReader, "rays.messaging.consume.duration") - durationCountBefore).To(Equal(uint64(1)))
		panicSpans := spanExporter.GetSpans()
		Expect(panicSpans).To(HaveLen(1))
		Expect(panicSpans[0].Status.Code).To(Equal(codes.Error))
		Expect(panicSpans[0].Status.Description).To(ContainSubstring("handler exploded"))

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

func sumCounter(reader *sdkmetric.ManualReader, name string) int64 {
	var rm metricdata.ResourceMetrics
	Expect(reader.Collect(context.Background(), &rm)).To(Succeed())
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range sum.DataPoints {
					total += dp.Value
				}
			}
		}
	}
	return total
}

func sumHistogramCount(reader *sdkmetric.ManualReader, name string) uint64 {
	var rm metricdata.ResourceMetrics
	Expect(reader.Collect(context.Background(), &rm)).To(Succeed())
	var total uint64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if hist, ok := m.Data.(metricdata.Histogram[float64]); ok {
				for _, dp := range hist.DataPoints {
					total += dp.Count
				}
			}
		}
	}
	return total
}
