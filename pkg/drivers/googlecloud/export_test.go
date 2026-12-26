package googlecloud

import (
	"github.com/ThreeDotsLabs/watermill"
	wmgcp "github.com/ThreeDotsLabs/watermill-googlecloud/v2/pkg/googlecloud"
	"github.com/ThreeDotsLabs/watermill/message"
)

func SetFactories(
	pubFn func(wmgcp.PublisherConfig, watermill.LoggerAdapter) (message.Publisher, error),
	subFn func(wmgcp.SubscriberConfig, watermill.LoggerAdapter) (message.Subscriber, error),
) func() {
	prevPub, prevSub := newGCPPublisher, newGCPSubscriber
	if pubFn != nil {
		newGCPPublisher = pubFn
	}
	if subFn != nil {
		newGCPSubscriber = subFn
	}
	return func() {
		newGCPPublisher, newGCPSubscriber = prevPub, prevSub
	}
}
