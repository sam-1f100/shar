package watch

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"google.golang.org/protobuf/proto"
)

// AddOrUpdateExecutionComplete - adds a durable consumer for the execution complete subject.
func AddOrUpdateExecutionComplete(ctx context.Context, js jetstream.JetStream, namespacce string, stream string, durableName string, memoryStorage bool, fn func(state *model.WorkflowState, vars model.Vars) error) (jetstream.ConsumeContext, error) { // nolint:ireturn
	consumer, err := js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Name:          durableName,
		Durable:       durableName,
		Description:   "A durable consumer for the execution complete subject",
		FilterSubject: subj.NS(messages.WorkflowExecutionComplete, namespacce),
		MemoryStorage: memoryStorage,
	})
	if err != nil {
		return nil, fmt.Errorf("create/update execution complete consumer: %w", err)
	}
	consumeContext, err := consumer.Consume(func(msg jetstream.Msg) {
		defer func() {
			err := msg.Ack()
			if err != nil {
				slog.Error("error acking execution complete: " + err.Error())
			}
		}()
		state := &model.WorkflowState{}
		if err := proto.Unmarshal(msg.Data(), state); err != nil {
			return
		}
		vars := model.NewVars()
		if err := vars.Decode(ctx, state.Vars); err != nil {
			panic(err)
		}
		if err := fn(state, vars); err != nil {
			slog.Error("error processing execution complete: " + err.Error())
		}
	})
	if err != nil {
		return nil, fmt.Errorf("consume execution complete: %w", err)
	}
	return consumeContext, nil
}

// RemoveExecutionComplete - removes the durable consumer for the execution complete subject.
func RemoveExecutionComplete(ctx context.Context, js jetstream.JetStream, stream string, durableName string, consumeContext jetstream.ConsumeContext) error {
	consumeContext.Stop()
	if err := js.DeleteConsumer(ctx, stream, durableName); err != nil {
		return fmt.Errorf("delete execution complete consumer: %w", err)
	}
	return nil
}
