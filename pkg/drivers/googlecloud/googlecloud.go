package googlecloud

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/ThreeDotsLabs/watermill"
	wmgcp "github.com/ThreeDotsLabs/watermill-googlecloud/v2/pkg/googlecloud"
	"github.com/ThreeDotsLabs/watermill/message"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultInstance           = "primary"
	maxGCPSubscriptionNameLen = 255
	gcpHashLen                = 16
)

// GoogleCloudConfigOverride can be implemented by a Rays Beam to customize Watermill Google Cloud Pub/Sub configs.
type GoogleCloudConfigOverride interface {
	GoogleCloudPublisherOverride(instance string, config *wmgcp.PublisherConfig)
	GoogleCloudSubscriberOverride(instance string, config *wmgcp.SubscriberConfig)
}

type googleCloudInstanceConfig struct {
	projectId                        string
	topicProjectId                   string
	doNotCreateTopicIfMissing        bool
	doNotCreateSubscriptionIfMissing bool
}

// GoogleCloudConfigurationProperties binds `rays.watermill.drivers.googlecloud` YAML configuration.
type GoogleCloudConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill.drivers"`
	googlecloud             map[string]googleCloudInstanceConfig
}

var _, _ = any(&GoogleCloudConfigurationProperties{}).(Stereotype)

func (p *GoogleCloudConfigurationProperties) configFor(instance string) googleCloudInstanceConfig {
	if p != nil {
		if cfg, ok := p.googlecloud[instance]; ok {
			return cfg
		}
		if cfg, ok := p.googlecloud[defaultInstance]; ok {
			return cfg
		}
	}
	return googleCloudInstanceConfig{}
}

var (
	newGCPPublisher = func(cfg wmgcp.PublisherConfig, logger watermill.LoggerAdapter) (message.Publisher, error) {
		return wmgcp.NewPublisher(cfg, logger)
	}
	newGCPSubscriber = func(cfg wmgcp.SubscriberConfig, logger watermill.LoggerAdapter) (message.Subscriber, error) {
		return wmgcp.NewSubscriber(cfg, logger)
	}
)

// Engine implements [WatermillDriverEngine] backed by Watermill Google Cloud Pub/Sub.
type Engine struct {
	props    *GoogleCloudConfigurationProperties
	override Optional[GoogleCloudConfigOverride]
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone Google Cloud Pub/Sub [WatermillDriverEngine].
func NewEngine(
	props *GoogleCloudConfigurationProperties,
	override Optional[GoogleCloudConfigOverride],
) *Engine {
	return &Engine{
		props:    props,
		override: override,
	}
}

// Publisher implements [WatermillDriverEngine].
func (e *Engine) Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	pubCfg := wmgcp.PublisherConfig{
		ProjectID:                 cfg.projectId,
		DoNotCreateTopicIfMissing: cfg.doNotCreateTopicIfMissing,
	}
	if ov, ok := e.override.Get(); ok {
		ov.GoogleCloudPublisherOverride(instance, &pubCfg)
	}
	pub, err := newGCPPublisher(pubCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "googlecloud", "instance", instance)
	}
	return pub, nil
}

// Subscriber implements [WatermillDriverEngine].
func (e *Engine) Subscriber(instance string, opts messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	subCfg := wmgcp.SubscriberConfig{
		ProjectID:                        cfg.projectId,
		TopicProjectID:                   cfg.topicProjectId,
		DoNotCreateTopicIfMissing:        cfg.doNotCreateTopicIfMissing,
		DoNotCreateSubscriptionIfMissing: cfg.doNotCreateSubscriptionIfMissing,
	}
	switch {
	case opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST:
		id := opts.SubscriberID
		if id == "" {
			id = watermill.NewUUID()
		}
		subCfg.GenerateSubscriptionName = func(topic string) string {
			return formatGCPSubscriptionName(topic, "broadcast", id)
		}
	case opts.ConsumerGroup != "":
		group := opts.ConsumerGroup
		subCfg.GenerateSubscriptionName = func(topic string) string {
			return formatGCPSubscriptionName(topic, "group", group)
		}
	}
	if ov, ok := e.override.Get(); ok {
		ov.GoogleCloudSubscriberOverride(instance, &subCfg)
	}
	sub, err := newGCPSubscriber(subCfg, logger)
	if err != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "googlecloud", "instance", instance)
	}
	return sub, nil
}

func sanitizeGCPName(s string) string {
	out := make([]byte, len(s))
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			out[i] = c
		} else {
			out[i] = '-'
		}
	}
	return string(out)
}

func formatGCPSubscriptionName(topic, kind, id string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s|%d:%s|%d:%s", len(topic), topic, len(kind), kind, len(id), id)))
	hash := hex.EncodeToString(sum[:])[:gcpHashLen]
	prefix := sanitizeGCPName(topic) + "-" + sanitizeGCPName(id)
	maxPrefix := maxGCPSubscriptionNameLen - 1 - gcpHashLen
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	return prefix + "-" + hash
}

// GoogleCloudAutoConfig registers the qualified `googlecloud` [WatermillDriverEngine] Beam.
type GoogleCloudAutoConfig struct {
	Configuration

	props    *GoogleCloudConfigurationProperties `@:"Inject"`
	override Optional[GoogleCloudConfigOverride] `@:"Inject"`
}

var _, _ = any(&GoogleCloudAutoConfig{}).(Stereotype)

// GoogleCloud registers the qualified `googlecloud` [WatermillDriverEngine].
func (a *GoogleCloudAutoConfig) GoogleCloud(_ struct {
	Qualifier `Name:"googlecloud"`
},
) WatermillDriverEngine {
	return NewEngine(a.props, a.override)
}
