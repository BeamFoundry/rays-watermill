package core

import (
	"slices"

	"github.com/ThreeDotsLabs/watermill"

	. "github.com/BeamFoundry/rays/pkg/core"
)

// WatermillLoggerPackage is the Go package path passed to [ContainerConfiguration.LoggerForPackage]
// so Watermill router and driver logs can be configured under `rays.logging.loggers`.
const WatermillLoggerPackage = "github.com/ThreeDotsLabs/watermill"

// RaysLoggerAdapter bridges Rays [Logging] to [watermill.LoggerAdapter].
type RaysLoggerAdapter struct {
	logger Logging
	fields watermill.LogFields
}

var _ watermill.LoggerAdapter = &RaysLoggerAdapter{}

// NewRaysLoggerAdapter creates a [watermill.LoggerAdapter] backed by Rays [Logging].
func NewRaysLoggerAdapter(logger Logging) *RaysLoggerAdapter {
	return &RaysLoggerAdapter{
		logger: logger,
	}
}

func (l *RaysLoggerAdapter) Error(msg string, err error, fields watermill.LogFields) {
	if l.logger == nil {
		return
	}
	args := l.flattenFields(fields)
	if err != nil {
		args = append(args, "error", err.Error())
	}
	l.logger.Error(msg, args...)
}

func (l *RaysLoggerAdapter) Info(msg string, fields watermill.LogFields) {
	if l.logger == nil {
		return
	}
	l.logger.Info(msg, l.flattenFields(fields)...)
}

func (l *RaysLoggerAdapter) Debug(msg string, fields watermill.LogFields) {
	if l.logger == nil {
		return
	}
	l.logger.Debug(msg, l.flattenFields(fields)...)
}

func (l *RaysLoggerAdapter) Trace(msg string, fields watermill.LogFields) {
	if l.logger == nil {
		return
	}
	l.logger.Trace(msg, l.flattenFields(fields)...)
}

func (l *RaysLoggerAdapter) With(fields watermill.LogFields) watermill.LoggerAdapter {
	merged := l.fields.Copy().Add(fields)
	return &RaysLoggerAdapter{
		logger: l.logger,
		fields: merged,
	}
}

func (l *RaysLoggerAdapter) flattenFields(extra watermill.LogFields) []any {
	merged := l.fields.Copy().Add(extra)
	if len(merged) == 0 {
		return nil
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	args := make([]any, 0, len(keys)*2)
	for _, k := range keys {
		args = append(args, k, merged[k])
	}
	return args
}
