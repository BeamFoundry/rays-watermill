// Package rayswatermill is the blank-import entrypoint that auto-configures
// BeamFoundry Rays messaging backed by ThreeDotsLabs Watermill, including the
// built-in in-process gochannel driver.
package rayswatermill

import (
	_ "github.com/BeamFoundry/rays-watermill/internal/autoconfig"   // register default config & autoconfig beams
	_ "github.com/BeamFoundry/rays-watermill/pkg/drivers/gochannel" // register built-in gochannel driver
)
