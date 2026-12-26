package aws_test

import (
	"context"
	"errors"
	"strings"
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

		// SQS Publisher & Subscriber + fallback missing instance + reject unsupported delivery modes
		_, err = engine.Publisher("primary", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Publisher("missing", watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		Expect(ov.cfgCalled && ov.sqsPubCalled && ov.sqsSubCalled).To(BeTrue())

		sqsBC, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", sqsBC, watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillConfigErrorName))

		sqsCG, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("workers"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("primary", sqsCG, watermill.NopLogger{})
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(WatermillConfigErrorName))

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
		Expect(len(q1)).To(BeNumerically("<=", 80))
		qFallback, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("not:an.arn"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(qFallback).To(HavePrefix("not-an-arn-"))
		Expect(len(qFallback)).To(BeNumerically("<=", 80))

		bcNamed, err := messaging.ApplySubscribeOptions(messaging.WithBroadcast(), messaging.WithSubscriberID("pod-3"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("snsvalid", bcNamed, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		q2, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("arn:aws:sns:us-east-1:123456789012:orders"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(q2).To(HavePrefix("orders-pod-3-"))
		Expect(len(q2)).To(BeNumerically("<=", 80))

		// Distinct (topic, group) pairs with same naive concatenation produce distinct queue names,
		// and long topic/group pairs stay within SQS's 80-character limit without colliding.
		cgC, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("c"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("snsvalid", cgC, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		qAmb1, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("arn:aws:sns:us-east-1:123456789012:a-b"))
		Expect(qErr).NotTo(HaveOccurred())

		cgBC, err := messaging.ApplySubscribeOptions(messaging.WithConsumerGroup("b-c"))
		Expect(err).NotTo(HaveOccurred())
		_, err = engine.Subscriber("snsvalid", cgBC, watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		qAmb2, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("arn:aws:sns:us-east-1:123456789012:a"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(qAmb1).NotTo(Equal(qAmb2))

		longTopic1 := sns.TopicArn("arn:aws:sns:us-east-1:123456789012:" + strings.Repeat("x", 75) + "1")
		longTopic2 := sns.TopicArn("arn:aws:sns:us-east-1:123456789012:" + strings.Repeat("x", 75) + "2")
		qLong1, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), longTopic1)
		Expect(qErr).NotTo(HaveOccurred())
		qLong2, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), longTopic2)
		Expect(qErr).NotTo(HaveOccurred())
		Expect(qLong1).To(HaveLen(80))
		Expect(qLong2).To(HaveLen(80))
		Expect(qLong1).NotTo(Equal(qLong2))

		// SNS default competing queue name generator
		_, err = engine.Subscriber("snsvalid", messaging.DefaultSubscribeOptions(), watermill.NopLogger{})
		Expect(err).NotTo(HaveOccurred())
		qDef, qErr := capturedSNS.GenerateSqsQueueName(context.Background(), sns.TopicArn("arn:aws:sns:us-east-1:123456789012:orders"))
		Expect(qErr).NotTo(HaveOccurred())
		Expect(qDef).To(HavePrefix("orders-snsvalid-"))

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
