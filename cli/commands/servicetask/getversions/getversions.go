package getversions

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/cli/flag"
	"gitlab.com/shar-workflow/shar/cli/output"
	"gitlab.com/shar-workflow/shar/cli/util"
)

// Cmd is the cobra command object
var Cmd = &cobra.Command{
	Use:   "getversions",
	Short: "get versions of a service task",
	Long:  ``,
	RunE:  run,
	Args:  cobra.ExactArgs(1),
}

func run(cmd *cobra.Command, args []string) error {
	if err := cmd.ValidateArgs(args); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	ctx := context.Background()
	shar := util.GetClient()
	if err := shar.Dial(ctx, flag.Value.Server); err != nil {
		return fmt.Errorf("dialling server: %w", err)
	}
	taskSpecName := args[0]
	taskSpecVersions, err := shar.GetTaskSpecVersions(ctx, taskSpecName)
	if err != nil {
		return fmt.Errorf("get task spec versions failed: %w", err)
	}
	output.Current.Output(map[string]any{
		"taskVersions": taskSpecVersions,
	})
	return nil
}
