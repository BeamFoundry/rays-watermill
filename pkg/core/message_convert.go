package core

import (
	"maps"

	"github.com/ThreeDotsLabs/watermill/message"

	"github.com/BeamFoundry/rays/pkg/messaging"
)

// ToWatermillMessage converts a Rays [*messaging.Message] into a Watermill [*message.Message],
// cloning payload and metadata and preserving context.
func ToWatermillMessage(msg *messaging.Message) *message.Message {
	if msg == nil {
		return nil
	}
	var payload message.Payload
	if msg.Payload != nil {
		payload = append(message.Payload(nil), msg.Payload...)
	}
	wm := message.NewMessage(msg.ID, payload)
	if len(msg.Metadata) > 0 {
		wm.Metadata = make(message.Metadata, len(msg.Metadata))
		maps.Copy(wm.Metadata, msg.Metadata)
	}
	wm.SetContext(msg.Context())
	return wm
}

// FromWatermillMessage converts a Watermill [*message.Message] into a Rays [*messaging.Message],
// cloning payload and metadata and preserving context.
func FromWatermillMessage(msg *message.Message) *messaging.Message {
	if msg == nil {
		return nil
	}
	var payload []byte
	if msg.Payload != nil {
		payload = append([]byte(nil), msg.Payload...)
	}
	rm := messaging.NewMessage(msg.UUID, payload)
	if len(msg.Metadata) > 0 {
		rm.Metadata = make(messaging.Metadata, len(msg.Metadata))
		maps.Copy(rm.Metadata, msg.Metadata)
	}
	rm.SetContext(msg.Context())
	return rm
}
