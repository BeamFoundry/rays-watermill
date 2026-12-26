package aws

import (
	"context"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-aws/sns"
	"github.com/ThreeDotsLabs/watermill-aws/sqs"
	"github.com/ThreeDotsLabs/watermill/message"
	awsapi "github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
)

func SetFactories(
	loadFn func(context.Context, ...func(*awsconfig.LoadOptions) error) (awsapi.Config, error),
	sqsPubFn func(sqs.PublisherConfig, watermill.LoggerAdapter) (message.Publisher, error),
	sqsSubFn func(sqs.SubscriberConfig, watermill.LoggerAdapter) (message.Subscriber, error),
	snsPubFn func(sns.PublisherConfig, watermill.LoggerAdapter) (message.Publisher, error),
	snsSubFn func(sns.SubscriberConfig, sqs.SubscriberConfig, watermill.LoggerAdapter) (message.Subscriber, error),
) func() {
	prevLoad, prevSQSPub, prevSQSSub, prevSNSPub, prevSNSSub := loadAWSConfig, newSQSPublisher, newSQSSubscriber, newSNSPublisher, newSNSSubscriber
	if loadFn != nil {
		loadAWSConfig = loadFn
	}
	if sqsPubFn != nil {
		newSQSPublisher = sqsPubFn
	}
	if sqsSubFn != nil {
		newSQSSubscriber = sqsSubFn
	}
	if snsPubFn != nil {
		newSNSPublisher = snsPubFn
	}
	if snsSubFn != nil {
		newSNSSubscriber = snsSubFn
	}
	return func() {
		loadAWSConfig, newSQSPublisher, newSQSSubscriber, newSNSPublisher, newSNSSubscriber = prevLoad, prevSQSPub, prevSQSSub, prevSNSPub, prevSNSSub
	}
}
