package kafka

import (
	"github.com/ThreeDotsLabs/watermill"
	wmkafka "github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"
)

func SetFactories(
	pubFn func(wmkafka.PublisherConfig, watermill.LoggerAdapter) (message.Publisher, error),
	subFn func(wmkafka.SubscriberConfig, watermill.LoggerAdapter) (message.Subscriber, error),
) func() {
	prevPub, prevSub := newKafkaPublisher, newKafkaSubscriber
	if pubFn != nil {
		newKafkaPublisher = pubFn
	}
	if subFn != nil {
		newKafkaSubscriber = subFn
	}
	return func() {
		newKafkaPublisher, newKafkaSubscriber = prevPub, prevSub
	}
}
