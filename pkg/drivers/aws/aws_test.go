package aws_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-aws/sns"
	"github.com/ThreeDotsLabs/watermill-aws/sqs"
	"github.com/ThreeDotsLabs/watermill/message"
	awsapi "github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/drivers/aws"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestAWS(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pkg/Drivers/AWS Suite")
}

type noopPubSub struct{}

func (noopPubSub) Publish(string, ...*message.Message) error { return nil }
func (noopPubSub) Subscribe(context.Context, string) (<-chan *message.Message, error) {
	return nil, nil //nolint:nilnil // Stub subscriber for factory wiring tests
}
func (noopPubSub) Close() error { return nil }

type testOverride struct {
	Component
	cfgCalled    bool
	sqsPubCalled bool
	sqsSubCalled bool
	snsPubCalled bool
	snsSubCalled bool
}

func (o *testOverride) AWSConfigOverride(_ string, _ *awsapi.Config) { o.cfgCalled = true }
func (o *testOverride) AWSSQSPublisherOverride(_ string, _ *sqs.PublisherConfig) {
	o.sqsPubCalled = true
}

func (o *testOverride) AWSSQSSubscriberOverride(_ string, _ *sqs.SubscriberConfig) {
	o.sqsSubCalled = true
}

func (o *testOverride) AWSSNSPublisherOverride(_ string, _ *sns.PublisherConfig) {
	o.snsPubCalled = true
}

func (o *testOverride) AWSSNSSubscriberOverride(_ string, _ *sns.SubscriberConfig) {
	o.snsSubCalled = true
}

var _ = Describe("AWS SQS/SNS Driver", func() {
	It("covers real constructors, SQS & SNS modes, ARN resolver, broadcast fan-out, overrides, and error paths", func() {
		// Real SQS and SNS constructors succeed offline (clients are lazy in aws-sdk-go-v2)
		engReal := aws.NewEngine(nil, OptionalEmpty[aws.AWSConfigOverride]())
		pubReal, err := engReal.Publisher("", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pubReal.Close()).To(Succeed())

		subReal, err := engReal.Subscriber("", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(subReal.Close()).To(Succeed())

		// Real SNS mode constructors via YAML
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"aws": map[string]any{
				"primary": map[string]any{
					"region":   "eu-west-1",
					"endpoint": "http://localhost:4566",
					"mode":     "sns",
				},
			},
		}, "rays.watermill.drivers")).To(Succeed())
		AddBeamFor(&aws.AWSConfigurationProperties{})
		AddBeamFor(&aws.AWSAutoConfig{})
		Expect(GetContainer().Initialize()).To(Succeed())
		realSNSEngine := GetBeamDefaultInstance[WatermillDriverEngine]()
		snsPubReal, err := realSNSEngine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(snsPubReal.Close()).To(Succeed())
		snsSubReal, err := realSNSEngine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(snsSubReal.Close()).To(Succeed())

		// Reset container and test full factory wiring, modes, errors, and overrides
		GetContainer().Reset()

		var capturedSNS sns.SubscriberConfig
		var loadErr, sqsPubErr, sqsSubErr, snsPubErr, snsSubErr error

		restore := aws.SetFactories(
			func(_ context.Context, _ ...func(*awsconfig.LoadOptions) error) (awsapi.Config, error) {
				if loadErr != nil {
					return awsapi.Config{}, loadErr
				}
				return awsapi.Config{Region: "us-east-1"}, nil
			},
			func(_ sqs.PublisherConfig, _ watermill.LoggerAdapter) (message.Publisher, error) {
				if sqsPubErr != nil {
					return nil, sqsPubErr
				}
				return noopPubSub{}, nil
			},
			func(_ sqs.SubscriberConfig, _ watermill.LoggerAdapter) (message.Subscriber, error) {
				if sqsSubErr != nil {
					return nil, sqsSubErr
				}
				return noopPubSub{}, nil
			},
			func(_ sns.PublisherConfig, _ watermill.LoggerAdapter) (message.Publisher, error) {
				if snsPubErr != nil {
					return nil, snsPubErr
				}
				return noopPubSub{}, nil
			},
			func(cfg sns.SubscriberConfig, _ sqs.SubscriberConfig, _ watermill.LoggerAdapter) (message.Subscriber, error) {
				capturedSNS = cfg
				if snsSubErr != nil {
					return nil, snsSubErr
				}
				return noopPubSub{}, nil
			},
		)
		defer restore()

		Expect(GetContainer().LoadConfigAt(map[string]any{
			"aws": map[string]any{
				"primary": map[string]any{
					"region":    "us-east-1",
					"endpoint":  "http://localhost:4566",
					"mode":      "sqs",
					"accountId": "",
				},
				"snsvalid": map[string]any{
					"region":    "us-east-1",
					"mode":      "sns",
					"accountId": "123456789012",
				},
				"snsbadacct": map[string]any{
					"region":    "us-east-1",
					"mode":      "sns",
					"accountId": " ",
				},
				"badmode": map[string]any{
					"mode": "kinesis",
				},
			},
		}, "rays.watermill.drivers")).To(Succeed())

		ov := &testOverride{}
		AddBeamFor(&aws.AWSConfigurationProperties{})
		AddBeamFor(&aws.AWSAutoConfig{})
		AddBeamFor(ov)
		Expect(GetContainer().Initialize()).To(Succeed())

		engine := GetBeamDefaultInstance[WatermillDriverEngine]()

		// SQS Publisher & Subscriber + fallback missing instance
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Publisher("missing", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(ov.cfgCalled && ov.sqsPubCalled && ov.sqsSubCalled).To(BeTrue())

		// SNS Publisher & Subscriber with ARN resolver, BROADCAST, and COMPETING queue name generators
		_, err = engine.Publisher("snsvalid", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(ov.snsPubCalled).To(BeTrue())

		bcAuto, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("snsvalid", bcAuto, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(ov.snsSubCalled).To(BeTrue())
		q1, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("arn:aws:sns:us-east-1:123456789012:orders"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(q1).To(HavePrefix("orders-"))
		qFallback, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("not-an-arn"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(qFallback).To(HavePrefix("not-an-arn-"))

		bcNamed, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast(), messaging.WithSubscriberID("pod-3"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("snsvalid", bcNamed, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		q2, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("arn:aws:sns:us-east-1:123456789012:orders"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(q2).To(Equal("orders-pod-3"))

		cgOpts, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("workers"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("snsvalid", cgOpts, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		q3, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("arn:aws:sns:us-east-1:123456789012:orders"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(q3).To(Equal("orders-workers"))
		q4, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("plain"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(q4).To(Equal("plain-workers"))

		// SNS default competing queue name generator
		_, err = engine.Subscriber("snsvalid", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		qDef, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("arn:aws:sns:us-east-1:123456789012:orders"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(qDef).To(Equal("orders-snsvalid"))

		// Bad SNS accountId triggers ARN topic resolver config error in Publisher & Subscriber
		_, err = engine.Publisher("snsbadacct", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		_, err = engine.Subscriber("snsbadacct", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		// Bad mode errors
		_, err = engine.Publisher("badmode", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		_, err = engine.Subscriber("badmode", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())

		// Bad SNS accountId resolver errors (empty/invalid account triggers GenerateArnTopicResolver error when region/account invalid)
		// Test loadAWSConfig error in Publisher & Subscriber
		loadErr = errors.New("load failed")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		loadErr = nil

		// SQS / SNS factory errors
		sqsPubErr = errors.New("sqs pub err")
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		sqsPubErr = nil

		sqsSubErr = errors.New("sqs sub err")
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		sqsSubErr = nil

		snsPubErr = errors.New("sns pub err")
		_, err = engine.Publisher("snsvalid", watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		snsPubErr = nil

		snsSubErr = errors.New("sns sub err")
		_, err = engine.Subscriber("snsvalid", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
	})
})
