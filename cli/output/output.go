package output

import (
	"io"
	"os"

	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/model"
)

// Outputter represents the output method
type Outputter interface {
	SetCmd(command *cobra.Command)
	OutputExecutionStatus(executionID string, states map[string][]*model.ProcessHistoryEntry)
	OutputDumpProcessInstance(history []*model.ProcessHistoryEntry)
	OutputDumpExecutionHistory(history []*model.ProcessHistoryEntry)
	Output(any)
}

// Current is the currently selected output method.
var Current Outputter

// Stream contains the output stream.  By default, this os.Stdout, however, for testing it can be set to a byte buffer for instance.
var Stream io.Writer = os.Stdout
