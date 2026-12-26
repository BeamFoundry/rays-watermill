package router

import (
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
)

// SetCreateRouter overrides Watermill router construction for testing.
func SetCreateRouter(fn func(message.RouterConfig, watermill.LoggerAdapter) (*message.Router, error)) func() {
	prev := createRouter
	createRouter = fn
	return func() {
		createRouter = prev
	}
}

// SetCreatePoisonQueue overrides poison queue middleware creation for testing.
func SetCreatePoisonQueue(fn func(message.Publisher, string) (message.HandlerMiddleware, error)) func() {
	prev := createPoisonQueue
	createPoisonQueue = fn
	return func() {
		createPoisonQueue = prev
	}
}
