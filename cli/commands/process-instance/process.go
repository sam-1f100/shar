package processinstance

import (
	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/cli/commands/process-instance/cancel"
	"gitlab.com/shar-workflow/shar/cli/commands/process-instance/dump"
)

// Cmd is the cobra command object
var Cmd = &cobra.Command{
	Use:   "process-instance",
	Short: "Commands for manipulating process instances",
	Long:  ``,
}

func init() {
	Cmd.AddCommand(cancel.Cmd)
	Cmd.AddCommand(dump.Cmd)
}
