package get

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
	Use:   "get",
	Short: "get specific versions of a workflow",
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
	id := args[0]
	wf, err := shar.GetWorkflow(ctx, id)
	if err != nil {
		return fmt.Errorf("get workflow versions failed: %w", err)
	}
	output.Current.Output(map[string]any{
		"Workflow": wf,
	})
	return nil
}
