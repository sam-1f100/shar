package client

import (
	"fmt"
	"github.com/caarlos0/env/v6"
	"github.com/nats-io/nats.go/jetstream"
	global_telemetry "gitlab.com/shar-workflow/shar/internal/common/global-telemetry"
	"go.opentelemetry.io/otel/attribute"
	resource2 "go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"log/slog"
)

// WithEphemeralStorage specifies a client store the result of all operations in memory.
func WithEphemeralStorage() ConfigurationOption { //nolint
	return ephemeralStorage{}
}

type ephemeralStorage struct{}

func (o ephemeralStorage) configure(client *Client) {
	client.storageType = jetstream.MemoryStorage
}

// WithConcurrency specifies the number of threads to process each service task.
func WithConcurrency(n int) ConfigurationOption { //nolint
	return concurrency{val: n}
}

type concurrency struct {
	val int
}

// ConfigurationOption represents an interface for configuring a client.
type ConfigurationOption interface {
	configure(client *Client)
}

func (o concurrency) configure(client *Client) {
	client.concurrency = o.val
}

// WithNoRecovery disables panic recovery for debugging.
func WithNoRecovery() ConfigurationOption { //nolint
	return noRecovery{}
}

type noRecovery struct {
}

func (o noRecovery) configure(client *Client) {
	client.noRecovery = true
}

// WithOpenTelemetry enables the flow of Open Telemetry Trace and Span IDs.
func WithOpenTelemetry() OpenTelemetry {
	return OpenTelemetry{}
}

// OpenTelemetry represents a type for enabling OpenTelemetry for a client.
type OpenTelemetry struct {
}

func (o OpenTelemetry) configure(client *Client) {
	client.telemetryConfig.Enabled = true
}

// WithNoOSSig disables SIGINT and SIGKILL processing within the client.
func WithNoOSSig() ConfigurationOption { //nolint
	return noOSSig{}
}

type noOSSig struct {
}

func (o noOSSig) configure(client *Client) {
	client.noOSSig = true
}

// WithNamespace applies a client namespace.
func WithNamespace(name string) ConfigurationOption { //nolint
	return namespace{name: name}
}

type namespace struct {
	name string
}

func (o namespace) configure(client *Client) {
	client.ns = o.name
}

// WithOTELService applies a open telemetry service and version.
func WithOTELService(name string, version string) ConfigurationOption { //nolint
	return rs{name: name, version: version}
}

type rs struct {
	name    string
	version string
}

func (o rs) configure(client *Client) {
	// Define our resource
	cfg := global_telemetry.EnvironmentConfig{}
	if err := env.Parse(&cfg); err != nil {
		panic(fmt.Errorf("failed to parse telemetry environment config: %w", err))
	}

	client.otelResource = resource2.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(o.name),
		semconv.ServiceVersion(o.version),
		attribute.String("environment", cfg.Environment),
		attribute.String("host.id", cfg.HostID),
	)
	client.otelServiceName = o.name
}

// WithLogger uses the passed logger for logging in the shar client
func WithLogger(logger *slog.Logger) ConfigurationOption { //nolint:ireturn
	return clientLogger{
		logger: logger,
	}
}

type clientLogger struct {
	logger *slog.Logger
}

func (cl clientLogger) configure(c *Client) {
	c.logger = cl.logger
}
