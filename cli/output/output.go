package output

import (
	"io"
	"os"

	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/model"
)

// Method represents the output method
type Method interface {
	OutputExecutionStatus(executionID string, states map[string][]*model.ProcessHistoryEntry)
	OutputLoadResult(executionID string)
	OutputListExecution(res []*model.ListExecutionItem)
	OutputCancelledProcessInstance(id string)
	OutputUserTaskIDs(ut []*model.GetUserTaskResponse)
	OutputWorkflow(res []*model.ListWorkflowResponse)
	OutputWorkflowVersion(workflow *model.Workflow)
	OutputWorkflowVersions(versions []*model.WorkflowVersion)
	OutputStartWorkflowResult(wfiID string, wfID string)
	SetCmd(command *cobra.Command)
	OutputAddTaskResult(taskID string)
	OutputServiceTasks(res []*model.TaskSpec)
	OutputServiceTaskVersion(taskSpec *model.TaskSpec)
	OutputServiceTaskVersions(versions []string)
	OutputServiceTaskUsageReport(res *model.TaskSpecUsageReport)
	OutputDumpProcessInstance(history []*model.ProcessHistoryEntry)
	OutputDumpExecutionHistory(history []*model.ProcessHistoryEntry)
	OutputMsg(map[string]any)
}

// Current is the currently selected output method.
var Current Method

// Stream contains the output stream.  By default, this os.Stdout, however, for testing it can be set to a byte buffer for instance.
var Stream io.Writer = os.Stdout
