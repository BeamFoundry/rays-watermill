package redisstream

import (
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
	"github.com/ThreeDotsLabs/watermill/message"
	goredis "github.com/redis/go-redis/v9"
)

func SetFactories(
	clientFn func(*goredis.UniversalOptions) goredis.UniversalClient,
	pubFn func(redisstream.PublisherConfig, watermill.LoggerAdapter) (message.Publisher, error),
	subFn func(redisstream.SubscriberConfig, watermill.LoggerAdapter) (message.Subscriber, error),
) func() {
	prevClient, prevPub, prevSub := newRedisClient, newRedisPublisher, newRedisSubscriber
	if clientFn != nil {
		newRedisClient = clientFn
	}
	if pubFn != nil {
		newRedisPublisher = pubFn
	}
	if subFn != nil {
		newRedisSubscriber = subFn
	}
	return func() {
		newRedisClient, newRedisPublisher, newRedisSubscriber = prevClient, prevPub, prevSub
	}
}
