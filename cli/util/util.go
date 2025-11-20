package util

import (
	"context"
	"fmt"

	"gitlab.com/shar-workflow/shar/cli/config"
	"gitlab.com/shar-workflow/shar/client"
)

// GetClient returns a client instance of the SHAR system with the specified namespace.
func GetClient(ctx context.Context) (*client.Client, error) {
	cl := client.New(client.WithNamespace(config.Settings.SharNamespace))
	if err := cl.Dial(ctx, config.Settings.NatsURL); err != nil {
		return nil, fmt.Errorf("client dial: %w", err)
	}
	return cl, nil
}
