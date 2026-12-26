package core

import (
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	// WatermillErrorName is the default error name for general Watermill errors.
	WatermillErrorName = "WatermillError"
	// WatermillConfigErrorName indicates invalid rays-watermill configuration.
	WatermillConfigErrorName = "WatermillConfigError"
	// WatermillDriverErrorName indicates a Watermill driver creation or runtime failure.
	WatermillDriverErrorName = "WatermillDriverError"
	// WatermillRouterErrorName indicates a Watermill router setup or execution failure.
	WatermillRouterErrorName = "WatermillRouterError"
)

// NewWatermillError creates a structured Rays [Error] with the given Watermill error name.
func NewWatermillError(name, message string, args ...any) Error {
	if name == "" {
		name = WatermillErrorName
	}
	return NewError(name, message, args...)
}

// NewWatermillWrappedError wraps err in a structured Rays [Error] with the given Watermill error name.
func NewWatermillWrappedError(name string, err error, args ...any) Error {
	if name == "" {
		name = WatermillErrorName
	}
	return NewWrappedError(name, err, args...)
}
