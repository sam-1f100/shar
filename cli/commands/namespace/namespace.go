package namespace

import (
	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/cli/commands/namespace/list"
)

// Cmd is the cobra command object
var Cmd = &cobra.Command{
	Use:   "namespace",
	Short: "Commands for working with namespaces",
	Long:  ``,
}

func init() {
	Cmd.AddCommand(list.Cmd)
}
