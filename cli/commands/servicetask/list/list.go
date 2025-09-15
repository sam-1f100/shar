package list

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/cli/flag"
	"gitlab.com/shar-workflow/shar/cli/output"
	"gitlab.com/shar-workflow/shar/cli/util"
	"gitlab.com/shar-workflow/shar/model"
)

// Cmd is the cobra command object
var Cmd = &cobra.Command{
	Use:   "list",
	Short: "Lists service tasks",
	Long:  ``,
	RunE:  run,
	Args:  cobra.MatchAll(cobra.NoArgs),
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
	taskSpecs, err := shar.ListTaskSpecs(ctx, false)
	if err != nil {
		return fmt.Errorf("send message failed: %w", err)
	}

	var data map[string]any
	if !flag.Value.Raw {
		data = map[string]any{
			"Tasks": taskNamesFrom(taskSpecs),
		}
	} else {
		data = map[string]any{
			"Tasks": taskSpecs,
		}
	}
	output.Current.Output(data)
	return nil
}

func taskNamesFrom(taskSpecs []*model.TaskSpec) []string {
	var names []string
	for _, taskSpec := range taskSpecs {
		names = append(names, taskSpec.Metadata.Type)
	}

	return names
}

func init() {
	Cmd.Flags().StringVarP(&flag.Value.CorrelationKey, flag.CorrelationKey, flag.CorrelationKeyShort, "", "a correlation key for the message")
	Cmd.Flags().BoolVarP(&flag.Value.Raw, flag.Raw, flag.RawShort, false, "entire, unfiltered json output")
}
