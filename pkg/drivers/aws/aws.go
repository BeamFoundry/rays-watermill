package aws

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-aws/sns"
	"github.com/ThreeDotsLabs/watermill-aws/sqs"
	"github.com/ThreeDotsLabs/watermill/message"
	awsapi "github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"

	. "github.com/BeamFoundry/rays-watermill/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultInstance    = "primary"
	defaultRegion      = "us-east-1"
	modeSQS            = "sqs"
	modeSNS            = "sns"
	maxSQSQueueNameLen = 80
	sqsHashLen         = 16
)

// AWSConfigOverride can be implemented by a Rays Beam to customize AWS SDK, SQS, or SNS configs per instance.
type AWSConfigOverride interface {
	AWSConfigOverride(instance string, cfg *awsapi.Config)
	AWSSQSPublisherOverride(instance string, cfg *sqs.PublisherConfig)
	AWSSQSSubscriberOverride(instance string, cfg *sqs.SubscriberConfig)
	AWSSNSPublisherOverride(instance string, cfg *sns.PublisherConfig)
	AWSSNSSubscriberOverride(instance string, cfg *sns.SubscriberConfig)
}

type awsInstanceConfig struct {
	region               string
	endpoint             string
	mode                 string
	accountId            string
	doNotCreateIfMissing bool
}

func (c *awsInstanceConfig) resolvedRegion() string {
	if c.region == "" {
		return defaultRegion
	}
	return c.region
}

func (c *awsInstanceConfig) resolvedMode() (string, Error) {
	switch strings.ToLower(strings.TrimSpace(c.mode)) {
	case "", modeSQS:
		return modeSQS, nil
	case modeSNS:
		return modeSNS, nil
	default:
		return "", NewWatermillError(WatermillConfigErrorName, "unknown aws messaging mode (expected sqs or sns)", "mode", c.mode)
	}
}

// AWSConfigurationProperties binds `rays.watermill.drivers.aws` YAML configuration.
type AWSConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.watermill.drivers"`
	aws                     map[string]awsInstanceConfig
}

var _, _ = any(&AWSConfigurationProperties{}).(Stereotype)

func (p *AWSConfigurationProperties) configFor(instance string) awsInstanceConfig {
	if p != nil {
		if cfg, ok := p.aws[instance]; ok {
			return cfg
		}
		if cfg, ok := p.aws[defaultInstance]; ok {
			return cfg
		}
	}
	return awsInstanceConfig{}
}

var (
	loadAWSConfig   = awsconfig.LoadDefaultConfig
	newSQSPublisher = func(cfg sqs.PublisherConfig, logger watermill.LoggerAdapter) (message.Publisher, error) {
		return sqs.NewPublisher(cfg, logger)
	}
	newSQSSubscriber = func(cfg sqs.SubscriberConfig, logger watermill.LoggerAdapter) (message.Subscriber, error) {
		return sqs.NewSubscriber(cfg, logger)
	}
	newSNSPublisher = func(cfg sns.PublisherConfig, logger watermill.LoggerAdapter) (message.Publisher, error) {
		return sns.NewPublisher(cfg, logger)
	}
	newSNSSubscriber = func(cfg sns.SubscriberConfig, sqsCfg sqs.SubscriberConfig, logger watermill.LoggerAdapter) (message.Subscriber, error) {
		return sns.NewSubscriber(cfg, sqsCfg, logger)
	}
)

// Engine implements [WatermillDriverEngine] backed by Watermill AWS (SQS and SNS+SQS fan-out).
type Engine struct {
	props    *AWSConfigurationProperties
	override Optional[AWSConfigOverride]
}

var _ WatermillDriverEngine = &Engine{}

// NewEngine creates a standalone AWS [WatermillDriverEngine].
func NewEngine(
	props *AWSConfigurationProperties,
	override Optional[AWSConfigOverride],
) *Engine {
	return &Engine{
		props:    props,
		override: override,
	}
}

func (e *Engine) buildAWSConfig(instance string, cfg *awsInstanceConfig) (awsapi.Config, Error) {
	awsCfg, err := loadAWSConfig(context.Background(), awsconfig.WithRegion(cfg.resolvedRegion()))
	if err != nil {
		return awsapi.Config{}, NewWatermillWrappedError(WatermillDriverErrorName, err, "driver", "aws", "instance", instance)
	}
	if cfg.endpoint != "" {
		awsCfg.BaseEndpoint = awsapi.String(cfg.endpoint)
	}
	if ov, ok := e.override.Get(); ok {
		ov.AWSConfigOverride(instance, &awsCfg)
	}
	return awsCfg, nil
}

func buildSNSTopicResolver(cfg *awsInstanceConfig) (sns.TopicResolver, Error) {
	if cfg.accountId != "" {
		r, err := sns.NewGenerateArnTopicResolver(strings.TrimSpace(cfg.accountId), cfg.resolvedRegion())
		if err != nil {
			return nil, NewWatermillWrappedError(WatermillConfigErrorName, err, "driver", "aws")
		}
		return r, nil
	}
	return sns.TransparentTopicResolver{}, nil
}

// Publisher implements [WatermillDriverEngine].
func (e *Engine) Publisher(instance string, logger watermill.LoggerAdapter) (message.Publisher, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	mode, err := cfg.resolvedMode()
	if err != nil {
		return nil, err
	}
	awsCfg, err := e.buildAWSConfig(instance, &cfg)
	if err != nil {
		return nil, err
	}
	if mode == modeSNS {
		resolver, resErr := buildSNSTopicResolver(&cfg)
		if resErr != nil {
			return nil, resErr
		}
		pubCfg := sns.PublisherConfig{
			AWSConfig:                   awsCfg,
			TopicResolver:               resolver,
			DoNotCreateTopicIfNotExists: cfg.doNotCreateIfMissing,
		}
		if ov, ok := e.override.Get(); ok {
			ov.AWSSNSPublisherOverride(instance, &pubCfg)
		}
		pub, pubErr := newSNSPublisher(pubCfg, logger)
		if pubErr != nil {
			return nil, NewWatermillWrappedError(WatermillDriverErrorName, pubErr, "driver", "aws", "mode", modeSNS, "instance", instance)
		}
		return pub, nil
	}

	pubCfg := sqs.PublisherConfig{
		AWSConfig:                   awsCfg,
		DoNotCreateQueueIfNotExists: cfg.doNotCreateIfMissing,
	}
	if ov, ok := e.override.Get(); ok {
		ov.AWSSQSPublisherOverride(instance, &pubCfg)
	}
	pub, pubErr := newSQSPublisher(pubCfg, logger)
	if pubErr != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, pubErr, "driver", "aws", "mode", modeSQS, "instance", instance)
	}
	return pub, nil
}

// Subscriber implements [WatermillDriverEngine].
func (e *Engine) Subscriber(instance string, opts messaging.SubscribeOptions, logger watermill.LoggerAdapter) (message.Subscriber, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	mode, err := cfg.resolvedMode()
	if err != nil {
		return nil, err
	}
	awsCfg, err := e.buildAWSConfig(instance, &cfg)
	if err != nil {
		return nil, err
	}
	sqsCfg := sqs.SubscriberConfig{
		AWSConfig:                   awsCfg,
		DoNotCreateQueueIfNotExists: cfg.doNotCreateIfMissing,
	}
	if ov, ok := e.override.Get(); ok {
		ov.AWSSQSSubscriberOverride(instance, &sqsCfg)
	}
	if mode == modeSNS {
		resolver, resErr := buildSNSTopicResolver(&cfg)
		if resErr != nil {
			return nil, resErr
		}
		snsCfg := sns.SubscriberConfig{
			AWSConfig:     awsCfg,
			TopicResolver: resolver,
		}
		switch {
		case opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST:
			id := opts.SubscriberID
			if id == "" {
				id = watermill.NewUUID()
			}
			snsCfg.GenerateSqsQueueName = func(_ context.Context, topic sns.TopicArn) (string, error) {
				return formatSNSQueueName(topic, "broadcast", id), nil
			}
		case opts.ConsumerGroup != "":
			group := opts.ConsumerGroup
			snsCfg.GenerateSqsQueueName = func(_ context.Context, topic sns.TopicArn) (string, error) {
				return formatSNSQueueName(topic, "group", group), nil
			}
		default:
			snsCfg.GenerateSqsQueueName = func(_ context.Context, topic sns.TopicArn) (string, error) {
				return formatSNSQueueName(topic, "default", instance), nil
			}
		}
		if ov, ok := e.override.Get(); ok {
			ov.AWSSNSSubscriberOverride(instance, &snsCfg)
		}
		sub, subErr := newSNSSubscriber(snsCfg, sqsCfg, logger)
		if subErr != nil {
			return nil, NewWatermillWrappedError(WatermillDriverErrorName, subErr, "driver", "aws", "mode", modeSNS, "instance", instance)
		}
		return sub, nil
	}

	if opts.DeliveryMode == messaging.DeliveryModeValues.BROADCAST || opts.ConsumerGroup != "" {
		return nil, NewWatermillError(
			WatermillConfigErrorName,
			"aws sqs mode does not support BROADCAST delivery or multiple consumer groups; configure mode: sns for fan-out",
			"instance", instance,
			"deliveryMode", opts.DeliveryMode,
			"consumerGroup", opts.ConsumerGroup,
		)
	}

	sub, subErr := newSQSSubscriber(sqsCfg, logger)
	if subErr != nil {
		return nil, NewWatermillWrappedError(WatermillDriverErrorName, subErr, "driver", "aws", "mode", modeSQS, "instance", instance)
	}
	return sub, nil
}

func sanitizeSQSName(s string) string {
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

func formatSNSQueueName(topic sns.TopicArn, kind, id string) string {
	base := string(topic)
	if name, extractErr := sns.ExtractTopicNameFromTopicArn(topic); extractErr == nil {
		base = string(name)
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s|%d:%s|%d:%s", len(topic), string(topic), len(kind), kind, len(id), id)))
	hash := hex.EncodeToString(sum[:])[:sqsHashLen]
	prefix := sanitizeSQSName(base) + "-" + sanitizeSQSName(id)
	maxPrefix := maxSQSQueueNameLen - 1 - sqsHashLen
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	return prefix + "-" + hash
}

// AWSAutoConfig registers the qualified `aws` [WatermillDriverEngine] Beam.
type AWSAutoConfig struct {
	Configuration

	props    *AWSConfigurationProperties `@:"Inject"`
	override Optional[AWSConfigOverride] `@:"Inject"`
}

var _, _ = any(&AWSAutoConfig{}).(Stereotype)

// AWS registers the qualified `aws` [WatermillDriverEngine].
func (a *AWSAutoConfig) AWS(_ struct {
	Qualifier `Name:"aws"`
},
) WatermillDriverEngine {
	return NewEngine(a.props, a.override)
}
