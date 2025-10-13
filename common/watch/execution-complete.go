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

// ExecCompleteOptions defines configuration options for handling execution complete events.
// It allows filtering and customization of the consumer's behavior.
type ExecCompleteOptions struct {
	namespace         string
	memoryStorage     bool
	durableName       string
	executionIDFilter string
	processIDFilter   string
	stream            string
}

// ExecutionCompleteOption represents a function that modifies ExecCompleteOptions for execution complete events configuration.
type ExecutionCompleteOption func(options *ExecCompleteOptions)

// WithDurableName - set the durable name for the consumer.
func WithDurableName(durableName string) ExecutionCompleteOption {
	return func(options *ExecCompleteOptions) {
		options.durableName = durableName
	}
}

// WithMemoryStorage - use memory storage for ephemeral behaviour.
func WithMemoryStorage() ExecutionCompleteOption {
	return func(options *ExecCompleteOptions) {
		options.memoryStorage = true
	}
}

// WithNamespace - filter by namespace
func WithNamespace(namespace string) ExecutionCompleteOption {
	return func(options *ExecCompleteOptions) {
		options.namespace = namespace
	}
}

// WithExecutionID - filter by execution id
func WithExecutionID(filter string) ExecutionCompleteOption {
	return func(options *ExecCompleteOptions) {
		options.executionIDFilter = filter
	}
}

// WithProcessID - filter by process id
func WithProcessID(filter string) ExecutionCompleteOption {
	return func(options *ExecCompleteOptions) {
		options.processIDFilter = filter
	}
}

// AddOrUpdateExecutionComplete - adds a durable consumer for the execution complete subject.
func AddOrUpdateExecutionComplete(ctx context.Context, js jetstream.JetStream, fn func(state *model.WorkflowState, vars model.Vars) error, opts ...ExecutionCompleteOption) (jetstream.ConsumeContext, error) { // nolint:ireturn
	runOpt := &ExecCompleteOptions{
		stream:            "WORKFLOW",
		namespace:         "*",
		memoryStorage:     false,
		durableName:       "",
		executionIDFilter: "",
		processIDFilter:   "",
	}
	for _, o := range opts {
		o(runOpt)
	}
	consumer, err := js.CreateOrUpdateConsumer(ctx, runOpt.stream, jetstream.ConsumerConfig{
		Name:          runOpt.durableName,
		Durable:       runOpt.durableName,
		Description:   "A durable consumer for the execution complete subject",
		FilterSubject: subj.NS(messages.WorkflowExecutionComplete, runOpt.namespace),
		MemoryStorage: runOpt.memoryStorage,
		DeliverPolicy: jetstream.DeliverNewPolicy,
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
		if runOpt.executionIDFilter != "" && runOpt.executionIDFilter != state.ExecutionId {
			return
		}
		if runOpt.processIDFilter != "" && runOpt.processIDFilter != state.ProcessId {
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

// RemoveExecutionComplete - removes the subscription for the execution complete subject.  If a non-empty durable name is provided, it also removes the consumer.
func RemoveExecutionComplete(ctx context.Context, js jetstream.JetStream, stream string, durableName string, consumeContext jetstream.ConsumeContext) error {
	consumeContext.Stop()
	if durableName != "" {
		if err := js.DeleteConsumer(ctx, stream, durableName); err != nil {
			return fmt.Errorf("delete execution complete consumer: %w", err)
		}
	}
	return nil
}
