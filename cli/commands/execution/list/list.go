package list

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
	Use:   "list",
	Short: "List running executions",
	Long:  `shar list executions {workflowName}(optional)`,
	RunE:  run,
	Args:  cobra.MatchAll(cobra.MaximumNArgs(1)),
}

func run(cmd *cobra.Command, args []string) error {
	if err := cmd.ValidateArgs(args); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	ctx := context.Background()
	wfName := ""
	if len(args) > 0 {
		wfName = args[0]
	}
	shar := util.GetClient()
	if err := shar.Dial(ctx, flag.Value.Server); err != nil {
		return fmt.Errorf("dialling server: %w", err)
	}
	executions, err := shar.ListExecution(ctx, wfName)
	if err != nil {
		return fmt.Errorf("list executions: %w", err)
	}
	output.Current.Output(
		map[string]any{
			"Execution": executions,
		})
	return nil
}
