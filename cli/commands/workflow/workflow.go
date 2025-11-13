package workflow

import (
	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/cli/commands/workflow/get"
	"gitlab.com/shar-workflow/shar/cli/commands/workflow/getversions"
	"gitlab.com/shar-workflow/shar/cli/commands/workflow/list"
	"gitlab.com/shar-workflow/shar/cli/commands/workflow/prune"
	"gitlab.com/shar-workflow/shar/cli/commands/workflow/start"
)

// Cmd is the cobra command object
var Cmd = &cobra.Command{
	Use:   "workflow",
	Short: "Commands for dealing with workflows",
	Long:  ``,
}

func init() {
	Cmd.AddCommand(start.Cmd)
	Cmd.AddCommand(list.Cmd)
	Cmd.AddCommand(get.Cmd)
	Cmd.AddCommand(getversions.Cmd)
	Cmd.AddCommand(prune.Cmd)
}
