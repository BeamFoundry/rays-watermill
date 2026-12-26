package sql

import (
	stdsql "database/sql"

	"github.com/ThreeDotsLabs/watermill"
	wmsql "github.com/ThreeDotsLabs/watermill-sql/v4/pkg/sql"
	"github.com/ThreeDotsLabs/watermill/message"
)

func SetFactories(
	openFn func(string, string) (*stdsql.DB, error),
	pubFn func(wmsql.ContextExecutor, wmsql.PublisherConfig, watermill.LoggerAdapter) (message.Publisher, error),
	subFn func(wmsql.Beginner, wmsql.SubscriberConfig, watermill.LoggerAdapter) (message.Subscriber, error),
) func() {
	prevOpen, prevPub, prevSub := openSQLDB, newSQLPublisher, newSQLSubscriber
	if openFn != nil {
		openSQLDB = openFn
	}
	if pubFn != nil {
		newSQLPublisher = pubFn
	}
	if subFn != nil {
		newSQLSubscriber = subFn
	}
	return func() {
		openSQLDB, newSQLPublisher, newSQLSubscriber = prevOpen, prevPub, prevSub
	}
}
