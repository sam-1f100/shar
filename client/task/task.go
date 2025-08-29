package task

import (
	"context"
	"log/slog"

	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/model"
	"go.opentelemetry.io/otel/trace"
)

// JobClient represents a client that is sent to all service tasks to facilitate logging.
type JobClient interface {
	LogClient
	OriginalVars() (input model.Vars, output model.Vars)
	Headers(ctx context.Context) (map[string]string, error)
	CreateTraceSpan(ctx context.Context, spanName string) (context.Context, trace.Span)
	Namespace(ctx context.Context) string
}

// LogClient represents a client which is capable of logging to the SHAR infrastructure.
type LogClient interface {
	// Log logs to the underlying SHAR infrastructure.
	// Deprecated: Use Logger or LoggerWith to obtain a SHAR slog.Logger instance
	Log(ctx context.Context, level slog.Level, message string, attrs map[string]string) error
	// Logger returns a SHAR slog.Logger based on the default logger.  This is syntactic sugar around c.LoggerWith(slog.Default())
	Logger() *slog.Logger
}

// MessageClient represents a client which supports logging and sending Workflow Messages to the underlying SHAR infrastructure.
type MessageClient interface {
	LogClient
	// SendMessage sends a Workflow Message
	SendMessage(ctx context.Context, name string, key any, vars model.Vars) error
	Headers(ctx context.Context) (map[string]string, error)
	CreateTraceSpan(ctx context.Context, spanName string) (context.Context, trace.Span)
	Namespace(ctx context.Context) string
}

// ServiceFn provides the signature for service task functions.
type ServiceFn func(ctx context.Context, client JobClient, vars model.Vars) (model.Vars, error)

// ProcessTerminateFn provides the signature for process terminate functions.
type ProcessTerminateFn func(ctx context.Context, vars model.Vars, wfError *model.Error, endState model.CancellationState)

// SenderFn provides the signature for functions that can act as Workflow Message senders.
type SenderFn func(ctx context.Context, client MessageClient, vars model.Vars) error

// FatalErrorListenerFn is the signature of fatal error listener functions
type FatalErrorListenerFn func(ctx context.Context, msg jetstream.Msg) error

// ExecutionType defines the style of execution required for a function e.g. Strongly Typed, or vars Map[string]interface
type ExecutionType int

const (
	// ExecutionTypeVars signals a function is loosely typed.
	ExecutionTypeVars ExecutionType = iota
	// ExecutionTypeTyped signals a function is strongly typed.
	ExecutionTypeTyped
)

// FnDef is a general definition of a function including any mapping needed to call it.
type FnDef struct {
	Type       ExecutionType
	Fn         any
	OutMapping map[string]string
	InMapping  map[string]string
}
