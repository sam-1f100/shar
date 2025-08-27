package output

import (
	"fmt"
	"time"

	"github.com/pterm/pterm"
	"github.com/pterm/pterm/putils"
	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/model"
)

// Text provides a client output implementation for console
// Text provides a client output implementation for console
type Text struct {
	Cmd *cobra.Command
}

// SetCmd sets the active command on the output processor
func (c *Text) SetCmd(command *cobra.Command) {
	c.Cmd = command
}

// OutputStartWorkflowResult returns a CLI response
func (c *Text) OutputStartWorkflowResult(executionID string, wfID string) {
	fmt.Println("Execution:", executionID)
	fmt.Println("Workflow:", wfID)
}

// OutputWorkflow returns a CLI response
func (c *Text) OutputWorkflow(res []*model.ListWorkflowResponse) {
	for _, v := range res {
		fmt.Println(v.Name, v.Version)
	}
}

// OutputListExecution returns a CLI response
func (c *Text) OutputListExecution(res []*model.ListExecutionItem) {
	for i, v := range res {
		fmt.Println(i, ":", v.Id, "version", v.Version)
	}
}

// OutputUserTaskIDs returns a CLI response
func (c *Text) OutputUserTaskIDs(ut []*model.GetUserTaskResponse) {
	for i, v := range ut {
		fmt.Println(i, ": id:", v.TrackingId, "description:", v.Description)
	}
}

// OutputCancelledProcessInstance returns a CLI response
func (c *Text) OutputCancelledProcessInstance(id string) {
	fmt.Println("process instance", id, "cancelled.")
}

// OutputExecutionStatus outputs an execution status
func (c *Text) OutputExecutionStatus(executionID string, states map[string][]*model.ProcessHistoryEntry) {
	fmt.Println("Execution: " + executionID)

	ll := make(pterm.LeveledList, 0, len(states)*7+1)

	for p, sts := range states {
		ll = append(ll, pterm.LeveledListItem{Level: 0, Text: "Process ID: " + p})
		for _, st := range sts {
			ll = append(ll, pterm.LeveledListItem{Level: 0, Text: "Tracking ID: " + common.TrackingID(st.WorkflowState.Id).ID()})
			ll = append(ll, pterm.LeveledListItem{Level: 1, Text: "Element"})
			ll = append(ll, pterm.LeveledListItem{Level: 2, Text: "ID: " + st.WorkflowState.ElementId})
			ll = append(ll, pterm.LeveledListItem{Level: 1, Text: "Executing: " + readStringPtr(st.WorkflowState.Execute)})
			ll = append(ll, pterm.LeveledListItem{Level: 1, Text: "Since: " + time.Unix(0, st.WorkflowState.UnixTimeNano).Format("“2006-01-02T15:04:05.999999999Z07:00”")})
		}
	}
	root := putils.TreeFromLeveledList(ll)
	op, err := pterm.DefaultTree.WithRoot(root).Srender()
	if err != nil {
		panic(fmt.Errorf("render: %w", err))
	}
	if _, err := Stream.Write([]byte(op)); err != nil {
		panic(err)
	}
}

// OutputLoadResult returns a CLI response
func (c *Text) OutputLoadResult(workflowID string) {
	fmt.Println("Workflow id: " + workflowID)
}

// OutputAddTaskResult returns a CLI response
func (c *Text) OutputAddTaskResult(taskID string) {
	fmt.Println("Service task id: " + taskID)
}

// OutputServiceTasks returns a CLI response
func (c *Text) OutputServiceTasks(res []*model.TaskSpec) {
	for _, v := range res {
		fmt.Println(v.Metadata.Type)
	}
}

// OutputServiceTaskUsageReport formats a CLI service task usage report response as plain text
func (c *Text) OutputServiceTaskUsageReport(res *model.TaskSpecUsageReport) {
	fmt.Println("* WORKFLOWS referencing task")
	for _, wfName := range res.Workflow {
		fmt.Println(wfName)
	}

	fmt.Println("\n* PROCESSES referencing task")
	for _, processId := range res.Process {
		fmt.Println(processId)
	}

	fmt.Println("\n* active workflow ids referencing task")
	for _, wfId := range res.ExecutingWorkflow {
		fmt.Println(wfId)
	}

	fmt.Println("\n* active process instance ids referencing task")
	for _, processInstanceId := range res.ExecutingProcessInstance {
		fmt.Println(processInstanceId)
	}
}

func readStringPtr(ptr *string) string {
	if ptr == nil {
		return ""
	}

	return *ptr
}

// OutputDumpExecutionHistory outputs an execution's history
func (c *Text) OutputDumpExecutionHistory(history []*model.ProcessHistoryEntry) {
	if len(history) == 0 {
		return
	}
	ll := make(pterm.LeveledList, 0, len(history)*7+1)
	ll = append(ll, pterm.LeveledListItem{Level: 0, Text: "History"})
	for _, sts := range history {
		ll = append(ll, pterm.LeveledListItem{Level: 1, Text: "Process Instance ID: " + sts.WorkflowState.ProcessInstanceId})
		ll = append(ll, pterm.LeveledListItem{Level: 1, Text: "Tracking ID: " + common.TrackingID(sts.WorkflowState.Id).ID()})
		ll = append(ll, pterm.LeveledListItem{Level: 2, Text: "State: " + model.ProcessHistoryType.String(sts.ItemType)})
		ll = append(ll, pterm.LeveledListItem{Level: 2, Text: "ID: " + sts.WorkflowState.ElementId})
		ll = append(ll, pterm.LeveledListItem{Level: 2, Text: "Time: " + time.Unix(0, sts.WorkflowState.UnixTimeNano).Format("“2006-01-02T15:04:05.999999999Z07:00”")})
	}
	root := putils.TreeFromLeveledList(ll)
	op, err := pterm.DefaultTree.WithRoot(root).Srender()
	if err != nil {
		panic(fmt.Errorf("render: %w", err))
	}
	if _, err := Stream.Write([]byte(op)); err != nil {
		panic(err)
	}
}

// OutputDumpProcessInstance outputs a process instance's history
func (c *Text) OutputDumpProcessInstance(history []*model.ProcessHistoryEntry) {
	if len(history) == 0 {
		return
	}
	ll := make(pterm.LeveledList, 0, len(history)*7+1)
	ll = append(ll, pterm.LeveledListItem{Level: 0, Text: "Process Instance: " + common.TrackingID(history[0].WorkflowState.Id).ID()})
	for _, sts := range history {
		ll = append(ll, pterm.LeveledListItem{Level: 1, Text: "Tracking ID: " + common.TrackingID(sts.WorkflowState.Id).ID()})
		ll = append(ll, pterm.LeveledListItem{Level: 2, Text: "State: " + model.ProcessHistoryType.String(sts.ItemType)})
		ll = append(ll, pterm.LeveledListItem{Level: 2, Text: "ID: " + sts.WorkflowState.ElementId})
		ll = append(ll, pterm.LeveledListItem{Level: 2, Text: "Time: " + time.Unix(0, sts.WorkflowState.UnixTimeNano).Format("“2006-01-02T15:04:05.999999999Z07:00”")})
	}
	root := putils.TreeFromLeveledList(ll)
	op, err := pterm.DefaultTree.WithRoot(root).Srender()
	if err != nil {
		panic(fmt.Errorf("render: %w", err))
	}
	if _, err := Stream.Write([]byte(op)); err != nil {
		panic(err)
	}
}

// OutputMsg outputs the msg in text format
func (c *Text) OutputMsg(_ map[string]any) {
	//TODO implement
}

// TODO can we just impl these with %v format modifier??? They are just structs.
func (c *Text) OutputWorkflowVersion(workflow *model.Workflow)                   {}
func (c *Text) OutputWorkflowVersions(workflowVersions []*model.WorkflowVersion) {}

func (c *Text) OutputServiceTaskVersion(taskSpec *model.TaskSpec) {}
func (c *Text) OutputServiceTaskVersions(versions []string)       {}
