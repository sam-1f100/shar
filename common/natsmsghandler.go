package common

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/internal/common/natsobject"
	"google.golang.org/protobuf/proto"
)

type MessageSpec[Msg proto.Message] struct {
	MessageDescription string
	FilterSubject      string
	MaxConcurrency     int
	CreateMessageFn    func() Msg
	HandleMessageFn    func(ctx context.Context, m Msg)
}

type HandlerDependencies struct {
	Js                  jetstream.JetStream
	Closer              chan struct{}
	Logger              *slog.Logger
	PreProcessMessageFn func(context.Context, jetstream.Msg) context.Context
}

func Handle[Msg proto.Message](ctx context.Context, dependencies HandlerDependencies, messageSpec MessageSpec[Msg]) error {
	cfg := jetstream.ConsumerConfig{
		Description:   "ephemeral consumer for " + messageSpec.MessageDescription,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		DeliverPolicy: jetstream.DeliverNewPolicy,
		//TODO need to find out if there is a way to start from a prior point in stream.
		FilterSubject: messageSpec.FilterSubject,
		MaxAckPending: 65535,
	}

	consumer, err := dependencies.Js.CreateOrUpdateConsumer(ctx, natsobject.WORKFLOW_STREAM, cfg)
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

					message := messageSpec.CreateMessageFn()
					if err := proto.Unmarshal(msg.Data(), message); err != nil {
						dependencies.Logger.ErrorContext(ctx, "proto unmarshal error", "error", err)
						return
					}

					ctx = dependencies.PreProcessMessageFn(ctx, msg)

					messageSpec.HandleMessageFn(ctx, message)
				}()
			}
		}
	}()
	return nil
}
