package global_telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"sync"
	"time"

	"github.com/caarlos0/env/v6"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	"gitlab.com/shar-workflow/shar/common/version"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	log2 "go.opentelemetry.io/otel/log"
	noop2 "go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/sdk/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
	noop3 "go.opentelemetry.io/otel/trace/noop"
)

// Telemetry encapsulates providers and exporters for tracing, logging, and metrics, along with related resources and configuration.
type Telemetry struct {
	TracerProvider         trace.TracerProvider
	LoggerProvider         log2.LoggerProvider
	MeterProvider          metric.MeterProvider
	SpanExporter           sdktrace.SpanExporter
	LogExporter            sdklog.Exporter
	MetricExporter         sdkmetric.Exporter
	SlogHandler            slog.Handler
	Resource               *resource.Resource
	defaultSlogHandler     slog.Handler
	level                  slog.Level
	cfg                    *EnvironmentConfig
	isNoop                 bool
	defaultSlogHandlerLock sync.Mutex
}

var telSettingsLock sync.Mutex

// EnvironmentConfig defines configuration settings for the application's environment, such as service name and host ID.
type EnvironmentConfig struct {
	Endpoint        string `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
	TracesEndpoint  string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"`
	MetricsEndpoint string `env:"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"`
	LogsEndpoint    string `env:"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"`
	ServiceName     string `env:"OTEL_SERVICE_NAME" envDefault:"shar-telemetry"`
	Level           string `env:"OTEL_LOG_LEVEL" envDefault:"info"`
	Environment     string `env:"ENVIRONMENT" envDefault:"dev"`
	HostID          string `env:"HOST_ID" envDefault:"localhost"`
	TracesEnabled   bool
	MetricsEnabled  bool
	LogsEnabled     bool
	TracesURI       url.URL
	MetricsURI      url.URL
	LogsURI         url.URL
}

var telEnv *EnvironmentConfig
var telEnvMx sync.Mutex

// GetTelemetryEnvironment parses environment variables to configure and return a Telemetry instance with set endpoints.
// Returns the configured Telemetry object or an error if parsing fails.
func GetTelemetryEnvironment() (*EnvironmentConfig, error) {
	telEnvMx.Lock()
	defer telEnvMx.Unlock()
	if telEnv != nil {
		return telEnv, nil
	}
	cfg := &EnvironmentConfig{}
	if err := env.Parse(cfg); err != nil {
		return nil, fmt.Errorf("parse telemetry environment variables: %w", err)
	}
	// Global Setting
	if cfg.Endpoint != "" {
		u, err := url.Parse(cfg.Endpoint)
		if err != nil {
			return nil, fmt.Errorf("parse telemetry endpoint: %w", err)
		}
		cfg.TracesURI = *u
		cfg.LogsURI = *u
		cfg.MetricsURI = *u
		cfg.TracesEnabled = true
		cfg.MetricsEnabled = true
		cfg.LogsEnabled = true
	}
	type telCfg struct {
		Name     string
		Endpoint string
		URI      *url.URL
		Enabled  *bool
	}
	for _, c := range []telCfg{
		{"metrics", cfg.MetricsEndpoint, &cfg.MetricsURI, &cfg.MetricsEnabled},
		{"logs", cfg.LogsEndpoint, &cfg.LogsURI, &cfg.LogsEnabled},
		{"traces", cfg.TracesEndpoint, &cfg.TracesURI, &cfg.TracesEnabled},
	} {
		if c.Endpoint != "" {
			u, err := url.Parse(c.Endpoint)
			if err != nil {
				return nil, fmt.Errorf("parse telemetry %s endpoint: %w", c.Name, err)
			}
			*c.URI = *u
			*c.Enabled = true
		}
	}
	telEnv = cfg
	return cfg, nil
}

var setupOnce sync.Once
var telSettings map[string]*Telemetry

// Setup initializes telemetry for a given service, including tracing, logging, and metrics, using environment settings.
func Setup(ctx context.Context, service string) error {
	en, err := GetTelemetryEnvironment()
	if err != nil {
		return fmt.Errorf("parse environment config: %w", err)
	}

	// Define default resource
	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(service),
		semconv.ServiceVersion(version.Version),
		attribute.String("environment", en.Environment),
		attribute.String("host.id", en.HostID),
	)
	if err := setup(ctx, service, res); err != nil {
		return fmt.Errorf("setup telemetry: %w", err)
	}
	return nil
}

// SetupWithResource initializes telemetry for a given service, including tracing, logging, and metrics, using environment settings.
func SetupWithResource(ctx context.Context, service string, res *resource.Resource) error {
	envCfg := EnvironmentConfig{}
	if err := env.Parse(&envCfg); err != nil {
		return fmt.Errorf("parse environment config: %w", err)
	}

	if err := setup(ctx, service, res); err != nil {
		return fmt.Errorf("setup telemetry: %w", err)
	}
	return nil
}

func setup(ctx context.Context, service string, res *resource.Resource) (retErr error) {
	setupOnce.Do(func() {
		telSettingsLock.Lock()
		telSettings = make(map[string]*Telemetry)
		telSettingsLock.Unlock()
	})
	t := &Telemetry{}
	cfg, err := GetTelemetryEnvironment()
	if err != nil {
		retErr = fmt.Errorf("get telemetry environment: %w", err)
		return
	}
	t.cfg = cfg

	envCfg := EnvironmentConfig{}
	if err := env.Parse(&envCfg); err != nil {
		retErr = fmt.Errorf("parse environment config: %w", err)
		return
	}

	telSettingsLock.Lock()
	if _, ok := telSettings[service]; ok {
		telSettingsLock.Unlock()
		return nil
	}
	telSettingsLock.Unlock()

	t.Resource = res

	if err := setupTrace(ctx, t); err != nil {
		retErr = fmt.Errorf("setup trace: %w", err)
		return
	}
	if err := setupLogging(ctx, t); err != nil {
		retErr = fmt.Errorf("setup logging: %w", err)
		return
	}
	if err := setupMetrics(ctx, t); err != nil {
		retErr = fmt.Errorf("setup metrics: %w", err)
		return
	}

	telSettingsLock.Lock()
	telSettings[service] = t
	telSettingsLock.Unlock()
	return
}

func setupTrace(ctx context.Context, t *Telemetry) error {
	if !t.cfg.TracesEnabled {
		t.TracerProvider = noop3.NewTracerProvider()
		return nil
	}
	se, err := otlptracehttp.New(context.Background())
	if err != nil {
		return fmt.Errorf("create trace exporter: %w", err)
	}
	t.SpanExporter = se

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithResource(t.Resource),
		sdktrace.WithSpanProcessor(
			sdktrace.NewBatchSpanProcessor(t.SpanExporter),
		),
	)
	t.TracerProvider = tp
	return nil
}

func setupLogging(ctx context.Context, t *Telemetry) error {
	if !t.cfg.LogsEnabled {
		t.LoggerProvider = noop2.NewLoggerProvider()
		return nil
	}
	le, err := otlploghttp.New(ctx)
	if err != nil {
		return fmt.Errorf("create log exporter: %w", err)
	}
	t.LogExporter = le
	// Create the logger provider
	lp := log.NewLoggerProvider(
		log.WithResource(t.Resource),
		log.WithProcessor(
			log.NewSimpleProcessor(t.LogExporter),
		),
	)
	t.LoggerProvider = lp

	setDefaultSlogHandler(ctx, t, otelslog.NewHandler("", otelslog.WithLoggerProvider(t.LoggerProvider)))

	t.level = OtelEnvLevelToSlogLevel()
	return nil
}

func setupMetrics(ctx context.Context, t *Telemetry) error {
	if !t.cfg.MetricsEnabled {
		t.MeterProvider = noop.NewMeterProvider()
		return nil
	}
	me, err := otlpmetrichttp.New(ctx)
	if err != nil {
		return fmt.Errorf("create metrics exporter: %w", err)
	}
	t.MetricExporter = me

	t.MeterProvider = sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(t.Resource),
		sdkmetric.WithReader(
			// collects and exports metric data every N seconds.
			sdkmetric.NewPeriodicReader(t.MetricExporter, sdkmetric.WithInterval(10*time.Second)),
		),
	)
	return nil
}

// Shutdown gracefully shuts down telemetry providers, ensuring resources are released and data is flushed.
func Shutdown(ctx context.Context) error {
	telSettingsLock.Lock()
	defer telSettingsLock.Unlock()
	for _, t := range telSettings {
		if t.isNoop {
			return nil
		}
		if t.cfg.TracesEnabled {
			if err := t.TracerProvider.(*sdktrace.TracerProvider).Shutdown(ctx); err != nil {
				return fmt.Errorf("shutdown tracer provider: %w", err)
			}
		}
		if t.cfg.MetricsEnabled {
			// This is needed as shutdown is broken in the SDK.
			func() {
				defer func() {
					err := recover()
					slog.Error("shutdown metrics provider", "error", err)
				}()
				if err := t.MeterProvider.(*sdkmetric.MeterProvider).Shutdown(ctx); err != nil {
					slog.Error("shutdown metrics provider", "error", err)
				}
			}()
		}
		if t.cfg.LogsEnabled {
			if err := t.LoggerProvider.(*sdklog.LoggerProvider).Shutdown(ctx); err != nil {
				return fmt.Errorf("shutdown log provider: %w", err)
			}
		}
	}
	return nil
}

// DefaultLogger returns a configured slog.Logger instance, setting up telemetry and handlers based on the provided context.
// If addSource is true, log entries include their respective source location.
// This function uses the service context key to determine telemetry configuration for the service.
// Panics if telemetry settings are not properly initialized or unavailable for the requested service.
func DefaultLogger(ctx context.Context, addSource bool) *slog.Logger {
	if s := ctx.Value(ctxkey.Service); s == nil || s.(string) == "service.name" {
		ctx = context.WithValue(ctx, ctxkey.Service, "service.name")
	}

	t := Get(ctx)

	if getDefaultSlogHandler(ctx, t) == nil {

		handlers := make([]slog.Handler, 0)
		otelCfg, err := GetTelemetryEnvironment()
		if err != nil {
			panic(fmt.Errorf("getting telemetry settings: %w", err))
		}
		if otelCfg.LogsEnabled {
			handlers = append(handlers, t.SlogHandler)
		}
		handlers = append(handlers, NewTextHandler(t.level, addSource))
		setDefaultSlogHandler(ctx, t, NewMultiHandler(handlers))
	}
	return slog.New(getDefaultSlogHandler(ctx, t))
}

func getDefaultSlogHandler(ctx context.Context, t *Telemetry) slog.Handler {
	t.defaultSlogHandlerLock.Lock()
	defer t.defaultSlogHandlerLock.Unlock()
	return t.defaultSlogHandler
}

func setDefaultSlogHandler(ctx context.Context, t *Telemetry, slogH slog.Handler) {
	t.defaultSlogHandlerLock.Lock()
	defer t.defaultSlogHandlerLock.Unlock()
	t.defaultSlogHandler = slogH
}

// NoopTelemetry creates a no-operation telemetry setup with default logging, tracing, and metric providers for the given service.
func NoopTelemetry(ctx context.Context, service string) *Telemetry {
	ts := &Telemetry{
		level:          12,
		cfg:            &EnvironmentConfig{},
		LoggerProvider: noop2.NewLoggerProvider(),
		MeterProvider:  noop.NewMeterProvider(),
		TracerProvider: noop3.NewTracerProvider(),
	}
	ts.SlogHandler = NewTextHandler(slog.LevelInfo, false)
	setDefaultSlogHandler(ctx, ts, ts.SlogHandler)
	ts.level = slog.LevelInfo
	ts.isNoop = true
	telSettingsLock.Lock()
	telSettings[service] = ts
	telSettingsLock.Unlock()
	return ts
}

// NewTextHandler initialises a text handler writing to stdout for slog
func NewTextHandler(level slog.Level, addSource bool) slog.Handler {
	o := &slog.HandlerOptions{
		AddSource:   addSource,
		Level:       level,
		ReplaceAttr: nil,
	}
	return slog.NewTextHandler(os.Stdout, o)
}

// Get retrieves the Telemetry instance for the service stored in the given context.
// The context must contain a value for the ctxkey.Service key.
// Panics if the service key is missing in the context.
func Get(ctx context.Context) *Telemetry {
	s := ctx.Value(ctxkey.Service)
	if s == nil || s.(string) == "service.name" {
		t := NoopTelemetry(ctx, "anonymous")
		lg := slog.New(t.SlogHandler)
		lg.DebugContext(ctx, "no service in context")
		return t
	}
	service := s.(string)
	telSettingsLock.Lock()
	defer telSettingsLock.Unlock()
	return telSettings[service]
}

/*
// GetByName retrieves the Telemetry instance associated with the given service name from telSettings.
// Panics if no Telemetry service exists for the specified service name.
func GetByName(service string) *Telemetry {
	if _, ok := telSettings[service]; ok {
		panic("no telemetry service exists for service '" + service + "'")
	}
	return telSettings[service]
}

func getServiceName(ctx context.Context, config EnvironmentConfig) (string, error) {
	var svc = "anonymous"
	if config.ServiceName != "" {
		svc = config.ServiceName
	} else {
		if ctx.Value(ctxkey.Service) != nil {
			svc = ctx.Value(ctxkey.Service).(string)
		}
	}
	return svc, nil
}
*/

// OtelEnvLevelToSlogLevel maps the OTEL_LOG_LEVEL environment variable to a corresponding slog.Level value.
func OtelEnvLevelToSlogLevel() slog.Level {
	otelLevel := os.Getenv("OTEL_LOG_LEVEL")
	if otelLevel == "" {
		otelLevel = "info"
	}
	switch otelLevel {
	case "trace":
		return -8
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	case "fatal":
		return 12
	}
	return slog.LevelInfo
}
