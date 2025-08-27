package output

import (
	"encoding/json"

	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/model"
)

// Json contains the output methods for returning json CLI responses
type Json struct {
	Cmd *cobra.Command
}

// SetCmd sets the active command on the output processor
func (c *Json) SetCmd(command *cobra.Command) {
	c.Cmd = command
}

// OutputStartWorkflowResult returns a CLI response
func (c *Json) OutputStartWorkflowResult(executionID string, wfID string) {
	c.outJson(StartWorkflowResult{
		ExecutionID: executionID,
		WorkflowID:  wfID,
	})
}

// OutputWorkflow returns a CLI response
func (c *Json) OutputWorkflow(res []*model.ListWorkflowResponse) {
	c.outJson(WorkflowListOutput{
		Workflow: res,
	})
}

//TODO can we refactor outJson to accept map[string]any and delete all of the wrapper structs

// OutputWorkflowVersions returns a CLI response
func (c *Json) OutputWorkflowVersions(res []*model.WorkflowVersion) {
	c.outJson(WorkflowGetVersions{
		Versions: res,
	})
}

func (c *Json) OutputWorkflowVersion(workflow *model.Workflow) {
	c.outJson(WorkflowVersion{
		Workflow: workflow,
	})
}

// OutputListExecution returns a CLI response
func (c *Json) OutputListExecution(res []*model.ListExecutionItem) {
	c.outJson(ListExecutionOutput{
		Execution: res,
	})
}

// OutputUserTaskIDs returns a CLI response
func (c *Json) OutputUserTaskIDs(ut []*model.GetUserTaskResponse) {
	c.outJson(UserTaskIDsOutput{
		UserTasks: ut,
	})
}

// OutputExecutionStatus outputs an execution status to console
func (c *Json) OutputExecutionStatus(executionID string, processes map[string][]*model.ProcessHistoryEntry) {
	rs := make([]ProcessInstanceOutput, 0, len(processes))

	for pi, sts := range processes {
		pio := ProcessInstanceOutput{
			ProcessId:         "",
			ProcessInstanceId: pi,
			WorkflowName:      "",
			WorkflowId:        "",
			ExecutionId:       "",
			State:             make([]ProcessStatusListOutput, len(sts)),
		}
		for i, st := range sts {
			if i == 0 {
				pio.ProcessId = st.WorkflowState.ProcessId
				pio.WorkflowName = st.WorkflowState.WorkflowName
				pio.ProcessInstanceId = st.WorkflowState.ProcessInstanceId
				pio.WorkflowId = st.WorkflowState.WorkflowId
				pio.ExecutionId = st.WorkflowState.ExecutionId
			}
			pio.State[i] = ProcessStatusListOutput{
				ItemType:          model.ProcessHistoryType.String(st.ItemType),
				ElementId:         st.WorkflowState.ElementId,
				ElementName:       st.WorkflowState.ElementName,
				CancellationState: model.CancellationState.String(st.WorkflowState.State),
				UnixTimeNano:      st.WorkflowState.UnixTimeNano,
				Execute:           *st.WorkflowState.Execute,
				Id:                st.WorkflowState.Id,
				Compensating:      st.Compensating,
				PreviousActivity:  st.WorkflowState.PreviousActivity,
				PreviousElement:   st.WorkflowState.PreviousElement,
			}
		}
		rs = append(rs, pio)
	}
	c.outJson(ExecutionOutput{ExecutionId: executionID, Process: rs})
}

// OutputLoadResult returns a CLI response
func (c *Json) OutputLoadResult(workflowID string) {
	c.outJson(LoadWorkflowOutput{
		WorkflowID: workflowID,
	})
}

// OutputCancelledProcessInstance returns a CLI response
func (c *Json) OutputCancelledProcessInstance(id string) {
	c.outJson(CancelProcessInstanceOutput{
		Cancelled: id,
	})
}

func (c *Json) outJson(js any) {
	op, err := json.Marshal(&js)
	if err != nil {
		panic(err)
	}
	c.out(op)
}

func (c *Json) outJsonIndent(js any) {
	jsonBytes, err := json.MarshalIndent(js, "", "  ")
	if err != nil {
		panic(err)
	}
	c.out(jsonBytes)
}

func (c *Json) out(op []byte) {
	c.Cmd.Println(string(op) + "\n")
}

// OutputAddTaskResult returns a CLI response
func (c *Json) OutputAddTaskResult(taskID string) {
	c.outJson(AddTaskOutput{
		ServiceTaskID: taskID,
	})
}

// OutputServiceTasks returns a CLI response
func (c *Json) OutputServiceTasks(res []*model.TaskSpec) {
	ret := ListServiceTaskOutput{
		Tasks: res,
	}
	c.outJson(ret)
}

// OutputServiceTaskUsageReport returns a CLI service task usage report response in json format
func (c *Json) OutputServiceTaskUsageReport(res *model.TaskSpecUsageReport) {
	c.outJson(ServiceTaskUsageReportOutput{
		UsageReport: res,
	})
}

func (c *Json) OutputServiceTaskVersion(taskSpec *model.TaskSpec) {
	c.outJson(map[string]any{
		"taskSpec": taskSpec,
	})
}

func (c *Json) OutputServiceTaskVersions(taskVersions []string) {
	c.outJson(map[string]any{
		"taskVersions": taskVersions,
	})
}

// OutputDumpProcessInstance outputs a process instance's history
func (c *Json) OutputDumpProcessInstance(history []*model.ProcessHistoryEntry) {
	c.outJson(history)
}

// OutputDumpExecutionHistory outputs an execution's history
func (c *Json) OutputDumpExecutionHistory(history []*model.ProcessHistoryEntry) {
	c.outJson(history)
}

// OutputMsg outputs the content in json format
func (c *Json) OutputMsg(content map[string]any) {
	c.outJsonIndent(content)
}
