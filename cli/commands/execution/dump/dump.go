package dump

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/cli/flag"
	"gitlab.com/shar-workflow/shar/cli/output"
	"gitlab.com/shar-workflow/shar/cli/util"
	"gitlab.com/shar-workflow/shar/model"
	"golang.org/x/exp/slices"
)

// Cmd is the cobra command object
var Cmd = &cobra.Command{
	Use:   "dump",
	Short: "Dump an execution history",
	Long:  ``,
	RunE:  run,
	Args:  cobra.MatchAll(cobra.ExactArgs(1), cobra.OnlyValidArgs),
}

func run(cmd *cobra.Command, args []string) error {
	if err := cmd.ValidateArgs(args); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	ctx := context.Background()
	executionID := args[0]

	shar := util.GetClient()
	if err := shar.Dial(ctx, flag.Value.Server); err != nil {
		return fmt.Errorf("dialling server: %w", err)
	}
	ex, err := shar.ListExecutionProcesses(ctx, executionID)
	if err != nil {
		return fmt.Errorf("list execution processes: %w", err)
	}
	history := make([]*model.ProcessHistoryEntry, 0)
	for _, i := range ex.ProcessInstanceId {
		h, err := shar.GetProcessHistory(ctx, i)
		if err != nil {
			return fmt.Errorf("get process instance history: %w", err)
		}
		history = append(history, h...)
	}
	slices.SortFunc(history, func(a, b *model.ProcessHistoryEntry) int {
		if a.WorkflowState.UnixTimeNano > b.WorkflowState.UnixTimeNano {
			return -1
		}
		if a.WorkflowState.UnixTimeNano < b.WorkflowState.UnixTimeNano {
			return 1
		}
		return 0
	})
	output.Current.OutputDumpExecutionHistory(history)
	return nil
}
