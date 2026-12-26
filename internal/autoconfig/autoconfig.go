package autoconfig

import (
	"context"
	"embed"
	"sync"

	"github.com/BeamFoundry/rays"
	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	"github.com/BeamFoundry/rays-watermill/pkg/router"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

//go:embed config/*.yaml
var configFS embed.FS

func init() {
	//nolint:errcheck // Default embedded config FS registration during module init
	_ = rays.ApplicationContext().AddDefaultConfigFS(configFS)
}

// WatermillAutoConfiguration wires the Watermill [messaging.MessagingProvider],
// primary [messaging.PubSub], and [WatermillAccess] Beams into the Rays container.
type WatermillAutoConfiguration struct {
	Configuration
	ConditionalOnProperty `Name:"rays.watermill.enabled" MatchIfMissing:"true"`

	props         *WatermillConfigurationProperties `@:"Inject"`
	engines       map[string]WatermillDriverEngine  `@:"Inject"`
	logger        Logging                           `@:"Inject"`
	txManager     Optional[TransactionManager]      `@:"Inject"`
	middlewares   []WatermillMiddleware             `@:"Inject"`
	pubDecorators []WatermillPublisherDecorator     `@:"Inject"`
	subDecorators []WatermillSubscriberDecorator    `@:"Inject"`
}

var _, _ = any(&WatermillAutoConfiguration{}).(Stereotype)

// WatermillProvider constructs the internal [*router.WatermillMessagingProvider] singleton.
func (a *WatermillAutoConfiguration) WatermillProvider(
	_ struct {
		ConditionalOnMissingBeam
		Primary
	},
) (*router.WatermillMessagingProvider, Error) {
	var txMgr TransactionManager
	if tm, ok := a.txManager.Get(); ok {
		txMgr = tm
	}
	return router.NewWatermillMessagingProvider(
		a.props.ToProviderConfig(),
		a.engines,
		a.middlewares,
		a.pubDecorators,
		a.subDecorators,
		txMgr,
		NewRaysLoggerAdapter(a.logger),
	)
}

// PrimaryPubSub exposes the primary [messaging.PubSub] (satisfying PubSub, Publisher, and Subscriber injections).
func (a *WatermillAutoConfiguration) PrimaryPubSub(
	deps struct {
		ConditionalOnMissingBeam
		Primary
		provider messaging.MessagingProvider `@:"Inject"`
	},
) (messaging.PubSub, Error) {
	return deps.provider.Provide("default")
}

// WatermillAccess exposes native Watermill router/publisher/subscriber access.
func (a *WatermillAutoConfiguration) WatermillAccess(
	deps struct {
		ConditionalOnMissingBeam
		Primary
		provider *router.WatermillMessagingProvider `@:"Inject"`
	},
) WatermillAccess {
	return deps.provider.Access()
}

// WatermillRouterRunner keeps the container alive while the Watermill router is running
// during [ContainerConfiguration.Run].
type WatermillRouterRunner struct {
	Application
	ConditionalOnProperty `Name:"rays.watermill.enabled" MatchIfMissing:"true"`

	provider Optional[*router.WatermillMessagingProvider] `@:"Inject"`
}

var (
	_    BeamRunner = &WatermillRouterRunner{}
	_, _            = any(&WatermillRouterRunner{}).(Stereotype)
)

// Run implements [BeamRunner].
func (r *WatermillRouterRunner) Run(wg *sync.WaitGroup) {
	prov, ok := r.provider.Get()
	if !ok {
		return
	}
	wg.Go(func() {
		if err := prov.RouterManager().Start(context.Background()); err != nil {
			prov.Logger().Error("Watermill router failed to start", err, nil)
			return
		}
		prov.RouterManager().Wait()
	})
}

// WatermillLifecycleHook gracefully shuts down the Watermill router and all driver
// connections during container teardown.
type WatermillLifecycleHook struct {
	Component
	ConditionalOnProperty `Name:"rays.watermill.enabled" MatchIfMissing:"true"`

	provider Optional[messaging.MessagingProvider] `@:"Inject"`
}

var (
	_    BeamPreDestroy = &WatermillLifecycleHook{}
	_, _                = any(&WatermillLifecycleHook{}).(Stereotype)
)

// PreDestroy closes the active [messaging.MessagingProvider].
func (h *WatermillLifecycleHook) PreDestroy() Error {
	if prov, ok := h.provider.Get(); ok {
		return prov.Close()
	}
	return nil
}
