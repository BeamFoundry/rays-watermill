package nats

import (
	"github.com/ThreeDotsLabs/watermill"
	wmnats "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
)

func SetFactories(
	pubFn func(wmnats.PublisherConfig, watermill.LoggerAdapter) (message.Publisher, error),
	subFn func(wmnats.SubscriberConfig, watermill.LoggerAdapter) (message.Subscriber, error),
) func() {
	prevPub, prevSub := newNatsPublisher, newNatsSubscriber
	if pubFn != nil {
		newNatsPublisher = pubFn
	}
	if subFn != nil {
		newNatsSubscriber = subFn
	}
	return func() {
		newNatsPublisher, newNatsSubscriber = prevPub, prevSub
	}
}
