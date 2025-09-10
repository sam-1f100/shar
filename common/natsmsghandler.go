package common

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/internal/common/natsobject"
)

// MessageSpec defines the messages to be processed and how to process them
type MessageSpec struct {
	MessageDescription  string
	FilterSubject       string
	MaxConcurrency      int
	ConsumerCfgOptions  []ConsumerCfgOption
	PreProcessMessageFn func(context.Context, jetstream.Msg) context.Context
	HandleMsgFn         func(ctx context.Context, msg jetstream.Msg) error
}

// HandlerDependencies are components required by the message handler
type HandlerDependencies struct {
	Js     jetstream.JetStream
	Closer chan struct{}
	Logger *slog.Logger
}

// ConsumerCfgOption defines interface for specifying a particular consumer cfg option
type ConsumerCfgOption interface {
	Apply(cfg *jetstream.ConsumerConfig)
}

type listenFromPriorTime struct {
	durationAgo time.Duration
}

// Apply applies the consumer config option
func (d listenFromPriorTime) Apply(cfg *jetstream.ConsumerConfig) {
	priorTime := time.Now().Add(-d.durationAgo)
	cfg.OptStartTime = &priorTime
	cfg.DeliverPolicy = jetstream.DeliverByStartTimePolicy
}

// ListenFromPriorTime defines how long ago a consumer should start reading from
func ListenFromPriorTime(ago time.Duration) ConsumerCfgOption { //nolint:ireturn
	return listenFromPriorTime{ago}
}

// Handle the messages defined in the message spec
func Handle(ctx context.Context, dependencies HandlerDependencies, messageSpec MessageSpec) error {
	cfg := &jetstream.ConsumerConfig{
		Description:   "ephemeral consumer for " + messageSpec.MessageDescription,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		DeliverPolicy: jetstream.DeliverNewPolicy,
		FilterSubject: messageSpec.FilterSubject,
		MaxAckPending: 65535,
	}

	for _, cfgOption := range messageSpec.ConsumerCfgOptions {
		cfgOption.Apply(cfg)
	}

	consumer, err := dependencies.Js.CreateOrUpdateConsumer(ctx, natsobject.WORKFLOW_STREAM, *cfg)
	if err != nil {
		return fmt.Errorf("starting message handler: %w", err)
	}

	messagesContext, err := consumer.Messages(jetstream.PullMaxMessages(1))
	if err != nil {
		return fmt.Errorf("getting messages context: %w", err)
	}

	sem := make(chan struct{}, messageSpec.MaxConcurrency)
	go func() {
		for {
			select {
			case <-dependencies.Closer:
				messagesContext.Stop()
				return
			default:
				sem <- struct{}{}
				go func() {
					defer func() { <-sem }()
					msg, err := messagesContext.Next()
					if err != nil {
						if err.Error() != "nats: messages iterator closed" {
							dependencies.Logger.ErrorContext(ctx, "fetching "+messageSpec.MessageDescription+" message", "err", err)
						}
						return
					}
					defer func() {
						err = msg.Ack()
						if err != nil {
							dependencies.Logger.ErrorContext(ctx, "acking "+messageSpec.MessageDescription+" msg", "error", err)
						}
					}()

					if messageSpec.PreProcessMessageFn != nil {
						ctx = messageSpec.PreProcessMessageFn(ctx, msg)
					}

					err = messageSpec.HandleMsgFn(ctx, msg)
					if err != nil {
						dependencies.Logger.ErrorContext(ctx, "handle msg error", "error", err)
						return
					}
				}()
			}
		}
	}()
	return nil
}
