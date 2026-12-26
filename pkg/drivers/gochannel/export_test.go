package gochannel

import (
	"context"

	"github.com/ThreeDotsLabs/watermill/message"
	wmgochannel "github.com/ThreeDotsLabs/watermill/pubsub/gochannel"
)

func SetSubscribeFunc(fn func(*wmgochannel.GoChannel, context.Context, string) (<-chan *message.Message, error)) func() {
	prev := subscribeGoChannel
	subscribeGoChannel = fn
	return func() { subscribeGoChannel = prev }
}
