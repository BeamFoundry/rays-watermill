package amqp

import (
	"github.com/ThreeDotsLabs/watermill"
	wmamqp "github.com/ThreeDotsLabs/watermill-amqp/v3/pkg/amqp"
	"github.com/ThreeDotsLabs/watermill/message"
)

func SetFactories(
	pubFn func(wmamqp.Config, watermill.LoggerAdapter) (message.Publisher, error),
	subFn func(wmamqp.Config, watermill.LoggerAdapter) (message.Subscriber, error),
) func() {
	prevPub, prevSub := newAMQPPublisher, newAMQPSubscriber
	if pubFn != nil {
		newAMQPPublisher = pubFn
	}
	if subFn != nil {
		newAMQPSubscriber = subFn
	}
	return func() {
		newAMQPPublisher, newAMQPSubscriber = prevPub, prevSub
	}
}
