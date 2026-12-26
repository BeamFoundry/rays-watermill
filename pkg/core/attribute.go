package core

import (
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	// WatermillBrokerPrefix namespaces parent [messaging.Broker] values written by [WatermillBrokerEvaluator].
	WatermillBrokerPrefix = "rays.watermill"
	// WatermillBrokerAttributeName is the [Beam.Attributes] key written by [WatermillBrokerEvaluator].
	WatermillBrokerAttributeName = "WatermillBroker"
	defaultBrokerInstance        = "primary"
)

// WatermillBroker is a derived [messaging.Broker] [BeamAttribute] scoped to Watermill brokers.
//
// When embedded on a Beam (untagged or with a `Name:"<broker>"` struct tag), it registers:
//   - "WatermillBroker": "<broker>" (defaulting to "primary")
//   - parent "Broker": "rays.watermill.<broker>"
type WatermillBroker interface {
	messaging.Broker
	_WatermillBroker()
}

// WatermillBrokerEvaluator evaluates [WatermillBroker] and its parent [messaging.Broker] attribute.
type WatermillBrokerEvaluator struct {
	WatermillBroker
}

var (
	_, _                               = any(&WatermillBrokerEvaluator{}).(DerivedBeamAttributeEvaluator)
	_    DerivedBeamAttributeEvaluator = &WatermillBrokerEvaluator{}
)

// EvaluateBeamAttribute implements [BeamAttributeEvaluator].
func (e *WatermillBrokerEvaluator) EvaluateBeamAttribute(beam Beam) (string, Error) {
	vals, err := DefaultTypeCache.ParseForInterface[WatermillBroker](beam.AnnotatedType())
	if err != nil {
		return "", err
	}
	name := vals.GetOrDefault("Name", defaultBrokerInstance)
	if name == "" {
		name = defaultBrokerInstance
	}
	return name, nil
}

// EvaluateParentBeamAttribute implements [DerivedBeamAttributeEvaluator].
func (e *WatermillBrokerEvaluator) EvaluateParentBeamAttribute(beam Beam) (string, Error) {
	return WatermillBrokerPrefix + "." + beam.Attributes()[WatermillBrokerAttributeName], nil
}
