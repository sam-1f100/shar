package list

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/cli/output"
	"gitlab.com/shar-workflow/shar/cli/util"
)

// Cmd is the cobra command object
var Cmd = &cobra.Command{
	Use:   "list",
	Short: "Lists available workflows",
	Long:  ``,
	RunE:  run,
	Args:  cobra.NoArgs,
}

func run(cmd *cobra.Command, args []string) error {
	if err := cmd.ValidateArgs(args); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	ctx := context.Background()
	shar, err := util.GetClient(ctx)
	if err != nil {
		return fmt.Errorf("get client: %w", err)
	}
	workflows, err := shar.ListWorkflows(ctx)
	if err != nil {
		return fmt.Errorf("list workflow failed: %w", err)
	}
	output.Current.Output(map[string]any{
		"Workflow": workflows,
	})
	return nil
}
