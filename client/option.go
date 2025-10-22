package client

import (
	"fmt"
	"log/slog"

	"github.com/caarlos0/env/v6"
	"github.com/nats-io/nats.go/jetstream"
	global_telemetry "gitlab.com/shar-workflow/shar/internal/common/global-telemetry"
	"go.opentelemetry.io/otel/attribute"
	resource2 "go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// ConfigurationOption represents an interface for configuring a client.
type ConfigurationOption func(*Client)

// WithZone specifies the receive zone this client is bound to
func WithZone(name string) ConfigurationOption { // nolint
	return func(client *Client) {
		client.zone = name
	}
}

// WithEphemeralStorage specifies a client store the result of all operations in memory.
func WithEphemeralStorage() ConfigurationOption { //nolint
	return func(client *Client) {
		client.storageType = jetstream.MemoryStorage
	}
}

// WithConcurrency specifies the number of threads to process each service task.
func WithConcurrency(n int) ConfigurationOption { //nolint
	return func(client *Client) {
		client.concurrency = n
	}
}

// WithNoRecovery disables panic recovery for debugging.
func WithNoRecovery() ConfigurationOption { //nolint
	return func(c *Client) {
		c.noRecovery = true
	}
}

// WithOpenTelemetry enables the flow of Open Telemetry Trace and Span IDs.
func WithOpenTelemetry() ConfigurationOption {
	return func(c *Client) {
		c.telemetryConfig.Enabled = true
	}
}

// WithNoOSSig disables SIGINT and SIGKILL processing within the client.
func WithNoOSSig() ConfigurationOption { //nolint
	return func(c *Client) {
		c.noOSSig = true
	}
}

// WithNamespace applies a client namespace.
func WithNamespace(name string) ConfigurationOption { //nolint
	return func(c *Client) {
		c.ns = name
	}
}

// WithOTELService applies a open telemetry service and version.
func WithOTELService(name string, version string) ConfigurationOption { //nolint
	return func(client *Client) {
		// Define our resource
		cfg := global_telemetry.EnvironmentConfig{}
		if err := env.Parse(&cfg); err != nil {
			panic(fmt.Errorf("failed to parse telemetry environment config: %w", err))
		}

		client.otelResource = resource2.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName(name),
			semconv.ServiceVersion(version),
			attribute.String("environment", cfg.Environment),
			attribute.String("host.id", cfg.HostID),
		)
		client.otelServiceName = name
	}
}

// WithLogger uses the passed logger for logging in the shar client
func WithLogger(logger *slog.Logger) ConfigurationOption { //nolint:ireturn
	return func(client *Client) {
		client.logger = logger
	}
}
