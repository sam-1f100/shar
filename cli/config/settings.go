package config

import (
	"fmt"

	"github.com/caarlos0/env/v6"
	"gitlab.com/shar-workflow/shar/cli/flag"
)

// Variables holds configuration variables
type Variables struct {
	NatsURL       string `env:"NATS_URL" envDefault:"nats://127.0.0.1:4222"`
	SharNamespace string `env:"SHAR_NAMESPACE" envDefault:"default"`
}

// Settings holds the configuration
var Settings Variables

// LoadSettings loads the configuration from environment variables and command line flags
func LoadSettings() {
	if err := env.Parse(&Settings); err != nil {
		panic(fmt.Sprintf("parse environment variables: %s", err.Error()))
	}
	if flag.Value.Server != "" {
		Settings.NatsURL = flag.Value.Server
	}
	if flag.Value.Namespace != "" {
		Settings.SharNamespace = flag.Value.Namespace
	}
}
