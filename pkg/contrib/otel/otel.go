// Package otel provides OpenTelemetry tracing, W3C trace context propagation,
// and metrics instrumentation for rays-watermill.
//
// Underscore-importing this package registers [OtelWatermillInstrument], which
// implements both [WatermillPublisherDecorator] and [WatermillMiddleware] so every
// published and consumed message automatically propagates trace context via
// message metadata and emits OpenTelemetry spans and metrics.
package otel

import (
	"context"
	"fmt"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	oteltrace "go.opentelemetry.io/otel/trace"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	instrumentationScope = "github.com/BeamFoundry/rays-watermill/pkg/contrib/otel"
	attrMessagingSystem  = "messaging.system"
	attrDestinationName  = "messaging.destination.name"
	attrBroker           = "messaging.broker"
)

type otelWatermillConfig struct {
	withoutMetrics bool
	withoutTraces  bool
}

type metadataCarrier message.Metadata

func (c metadataCarrier) Get(key string) string {
	return message.Metadata(c).Get(key)
}

func (c metadataCarrier) Set(key, value string) {
	message.Metadata(c).Set(key, value)
}

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

// OtelWatermillInstrument instruments Watermill publishers and router handlers
// with OpenTelemetry spans, W3C trace context propagation, and metrics.
type OtelWatermillInstrument struct {
	Component

	env            Environment `@:"Inject"`
	published      otelmetric.Int64Counter
	publishErrors  otelmetric.Int64Counter
	consumed       otelmetric.Int64Counter
	consumeErrors  otelmetric.Int64Counter
	pubDuration    otelmetric.Float64Histogram
	subDuration    otelmetric.Float64Histogram
	tracer         oteltrace.Tracer
	propagator     propagation.TextMapPropagator
	meterProvider  Optional[otelmetric.MeterProvider]      `@:"Inject"`
	tracerProvider Optional[oteltrace.TracerProvider]      `@:"Inject"`
	propBeam       Optional[propagation.TextMapPropagator] `@:"Inject"`
	metricsEnabled bool
	tracesEnabled  bool
}

var (
	_    WatermillPublisherDecorator = &OtelWatermillInstrument{}
	_    WatermillMiddleware         = &OtelWatermillInstrument{}
	_, _                             = any(&OtelWatermillInstrument{}).(Stereotype)
)

// NewOtelWatermillInstrument creates a standalone [OtelWatermillInstrument] for programmatic use or testing.
func NewOtelWatermillInstrument(
	mp otelmetric.MeterProvider,
	tp oteltrace.TracerProvider,
	prop propagation.TextMapPropagator,
	enableMetrics, enableTraces bool,
) (*OtelWatermillInstrument, Error) {
	inst := &OtelWatermillInstrument{
		metricsEnabled: enableMetrics,
		tracesEnabled:  enableTraces,
	}
	if err := inst.initInstruments(mp, tp, prop); err != nil {
		return nil, err
	}
	return inst, nil
}

// PostConstruct configures OpenTelemetry instruments from `rays.watermill.otel`.
func (o *OtelWatermillInstrument) PostConstruct() Error {
	var cfg otelWatermillConfig
	if o.env != nil {
		if err := o.env.ConfigUnmarshall("rays.watermill.otel", &cfg); err != nil && err.Name() != "KeyNotFoundError" {
			return err
		}
	}
	o.metricsEnabled = !cfg.withoutMetrics
	o.tracesEnabled = !cfg.withoutTraces

	var mp otelmetric.MeterProvider
	if p, ok := o.meterProvider.Get(); ok {
		mp = p
	}
	var tp oteltrace.TracerProvider
	if p, ok := o.tracerProvider.Get(); ok {
		tp = p
	}
	var prop propagation.TextMapPropagator
	if p, ok := o.propBeam.Get(); ok {
		prop = p
	}
	return o.initInstruments(mp, tp, prop)
}

func (o *OtelWatermillInstrument) initInstruments(
	mp otelmetric.MeterProvider,
	tp oteltrace.TracerProvider,
	prop propagation.TextMapPropagator,
) Error {
	if prop == nil {
		prop = otel.GetTextMapPropagator()
		if len(prop.Fields()) == 0 {
			prop = propagation.NewCompositeTextMapPropagator(
				propagation.TraceContext{},
				propagation.Baggage{},
			)
		}
	}
	o.propagator = prop

	if o.metricsEnabled {
		if mp == nil {
			mp = otel.GetMeterProvider()
		}
		meter := mp.Meter(instrumentationScope)
		counterSpecs := []struct {
			dest *otelmetric.Int64Counter
			name string
			desc string
		}{
			{&o.published, "rays.messaging.published", "Number of published messages"},
			{&o.publishErrors, "rays.messaging.publish.errors", "Number of failed publish attempts"},
			{&o.consumed, "rays.messaging.consumed", "Number of consumed messages"},
			{&o.consumeErrors, "rays.messaging.consume.errors", "Number of failed message handler invocations"},
		}
		for _, spec := range counterSpecs {
			c, err := meter.Int64Counter(spec.name, otelmetric.WithDescription(spec.desc))
			if err != nil {
				return NewWatermillWrappedError(WatermillErrorName, err)
			}
			*spec.dest = c
		}
		histSpecs := []struct {
			dest *otelmetric.Float64Histogram
			name string
			desc string
		}{
			{&o.pubDuration, "rays.messaging.publish.duration", "Duration of message publish calls in seconds"},
			{&o.subDuration, "rays.messaging.consume.duration", "Duration of message handler calls in seconds"},
		}
		for _, spec := range histSpecs {
			h, err := meter.Float64Histogram(spec.name, otelmetric.WithDescription(spec.desc), otelmetric.WithUnit("s"))
			if err != nil {
				return NewWatermillWrappedError(WatermillErrorName, err)
			}
			*spec.dest = h
		}
	}

	if o.tracesEnabled {
		if tp == nil {
			tp = otel.GetTracerProvider()
		}
		o.tracer = tp.Tracer(instrumentationScope)
	}
	return nil
}

// DecoratePublisher implements [WatermillPublisherDecorator].
func (o *OtelWatermillInstrument) DecoratePublisher(broker string, pub message.Publisher) (message.Publisher, Error) {
	if pub == nil {
		return nil, NewWatermillError(WatermillConfigErrorName, "publisher cannot be nil")
	}
	return &otelPublisher{
		next:   pub,
		inst:   o,
		broker: broker,
	}, nil
}

// Middleware implements [WatermillMiddleware].
func (o *OtelWatermillInstrument) Middleware() message.HandlerMiddleware {
	return func(next message.HandlerFunc) message.HandlerFunc {
		return func(msg *message.Message) ([]*message.Message, error) {
			ctx := msg.Context()
			topic := message.SubscribeTopicFromCtx(ctx)
			attrs := []attribute.KeyValue{
				attribute.String(attrMessagingSystem, "watermill"),
				attribute.String(attrDestinationName, topic),
			}

			if o.propagator != nil && len(msg.Metadata) > 0 {
				ctx = o.propagator.Extract(ctx, metadataCarrier(msg.Metadata))
			}

			var span oteltrace.Span
			if o.tracesEnabled && o.tracer != nil {
				ctx, span = o.tracer.Start(
					ctx,
					"messaging.process "+topic,
					oteltrace.WithSpanKind(oteltrace.SpanKindConsumer),
					oteltrace.WithAttributes(attrs...),
				)
				defer span.End()
			}
			msg.SetContext(ctx)

			start := time.Now()
			var handlerErr error
			defer func() {
				elapsed := time.Since(start).Seconds()
				recovered := recover()
				failed := handlerErr != nil || recovered != nil
				if o.metricsEnabled {
					o.consumed.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
					o.subDuration.Record(ctx, elapsed, otelmetric.WithAttributes(attrs...))
					if failed {
						o.consumeErrors.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
					}
				}
				if span != nil && failed {
					recordErr := handlerErr
					if recovered != nil {
						recordErr = fmt.Errorf("panic: %v", recovered)
					}
					span.RecordError(recordErr)
					span.SetStatus(codes.Error, recordErr.Error())
				}
				if recovered != nil {
					panic(recovered)
				}
			}()

			out, err := next(msg)
			handlerErr = err
			return out, err
		}
	}
}

type otelPublisher struct {
	next   message.Publisher
	inst   *OtelWatermillInstrument
	broker string
}

func (p *otelPublisher) Publish(topic string, messages ...*message.Message) error {
	attrs := []attribute.KeyValue{
		attribute.String(attrMessagingSystem, "watermill"),
		attribute.String(attrDestinationName, topic),
		attribute.String(attrBroker, p.broker),
	}

	metricCtx := context.Background()
	metricCtxSet := false
	var spans []oteltrace.Span
	for _, msg := range messages {
		if msg == nil {
			continue
		}
		msgCtx := msg.Context()
		if p.inst.tracesEnabled && p.inst.tracer != nil {
			var span oteltrace.Span
			msgCtx, span = p.inst.tracer.Start(
				msgCtx,
				"messaging.publish "+topic,
				oteltrace.WithSpanKind(oteltrace.SpanKindProducer),
				oteltrace.WithAttributes(attrs...),
			)
			spans = append(spans, span)
			msg.SetContext(msgCtx)
		}
		if !metricCtxSet {
			metricCtx = msgCtx
			metricCtxSet = true
		}
		if p.inst.propagator != nil {
			if msg.Metadata == nil {
				msg.Metadata = message.Metadata{}
			}
			p.inst.propagator.Inject(msgCtx, metadataCarrier(msg.Metadata))
		}
	}
	defer func() {
		for _, span := range spans {
			span.End()
		}
	}()

	start := time.Now()
	err := p.next.Publish(topic, messages...)
	elapsed := time.Since(start).Seconds()

	if p.inst.metricsEnabled {
		p.inst.published.Add(metricCtx, int64(len(messages)), otelmetric.WithAttributes(attrs...))
		p.inst.pubDuration.Record(metricCtx, elapsed, otelmetric.WithAttributes(attrs...))
		if err != nil {
			p.inst.publishErrors.Add(metricCtx, 1, otelmetric.WithAttributes(attrs...))
		}
	}
	if err != nil {
		for _, span := range spans {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
	}
	//nolint:wrapcheck // Transparently forwards underlying Watermill publisher error
	return err
}

func (p *otelPublisher) Close() error {
	//nolint:wrapcheck // Transparently forwards underlying Watermill publisher Close error
	return p.next.Close()
}
