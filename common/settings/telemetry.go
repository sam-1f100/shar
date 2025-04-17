package settings

import (
	"fmt"
	"github.com/caarlos0/env/v6"
	"net/url"
)

// Telemetry holds configuration and state for telemetry endpoints and their enablement status.
type Telemetry struct {
	Endpoint        string `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
	TracesEndpoint  string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"`
	MetricsEndpoint string `env:"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"`
	LogsEndpoint    string `env:"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"`
	TracesEnabled   bool
	MetricsEnabled  bool
	LogsEnabled     bool
	TracesURI       url.URL
	MetricsURI      url.URL
	LogsURI         url.URL
}

// GetTelemetryEnvironment parses environment variables to configure and return a Telemetry instance with set endpoints.
// Returns the configured Telemetry object or an error if parsing fails.
func GetTelemetryEnvironment() (*Telemetry, error) {
	cfg := &Telemetry{}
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
	return cfg, nil
}
