package config

import (
	"fmt"

	"github.com/caarlos0/env/v6"
)

// Settings is the settings provider for a SHAR server.
type Settings struct {
	Port                   int    `env:"SHAR_PORT" envDefault:"50000"`
	NatsURL                string `env:"NATS_URL" envDefault:"nats://127.0.0.1:4222"`
	NatsMaxReconnects      int    `env:"NATS_MAX_RECONNECTS" envDefault:"-1"`
	PanicRecovery          bool   `env:"SHAR_PANIC_RECOVERY" envDefault:"true"`
	Concurrency            int    `env:"SHAR_CONCURRENCY" envDefault:"10"`
	JetStreamDomain        string `env:"SHAR_JETSTREAM_DOMAIN" envDefault:""`
	HistoryStore           string `env:"SHAR_HISTORY_STORE" envDefault:"nats"`
	HistoryStoreConnection string `env:"SHAR_HISTORY_STORE_CONNECTION" envDefault:"postgres://shar_user:shar_user@localhost:5432/shar_db?sslmode=disable"`
}

// GetEnvironment pulls the active settings into a settings struct.
func GetEnvironment() (*Settings, error) {
	cfg := &Settings{}
	if err := env.Parse(cfg); err != nil {
		return nil, fmt.Errorf("parse environment variables: %w", err)
	}
	return cfg, nil
}
