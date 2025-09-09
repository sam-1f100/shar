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

// OutputExecutionStatus outputs an execution status to console
func (c *Json) OutputExecutionStatus(executionID string, processes map[string][]*model.ProcessHistoryEntry) {
	processStatus := make([]ProcessInstanceOutput, 0, len(processes))

	for pi, processHistory := range processes {
		pio := ProcessInstanceOutput{
			ProcessId:         "",
			ProcessInstanceId: pi,
			WorkflowName:      "",
			WorkflowId:        "",
			ExecutionId:       "",
			State:             make([]ProcessStatusListOutput, len(processHistory)),
		}
		for i, processHistoryItem := range processHistory {
			if i == 0 {
				pio.ProcessId = processHistoryItem.WorkflowState.ProcessId
				pio.WorkflowName = processHistoryItem.WorkflowState.WorkflowName
				pio.ProcessInstanceId = processHistoryItem.WorkflowState.ProcessInstanceId
				pio.WorkflowId = processHistoryItem.WorkflowState.WorkflowId
				pio.ExecutionId = processHistoryItem.WorkflowState.ExecutionId
			}
			pio.State[i] = ProcessStatusListOutput{
				ItemType:          model.ProcessHistoryType.String(processHistoryItem.ItemType),
				ElementId:         processHistoryItem.WorkflowState.ElementId,
				ElementName:       processHistoryItem.WorkflowState.ElementName,
				CancellationState: model.CancellationState.String(processHistoryItem.WorkflowState.State),
				UnixTimeNano:      processHistoryItem.WorkflowState.UnixTimeNano,
				Execute:           *processHistoryItem.WorkflowState.Execute,
				Id:                processHistoryItem.WorkflowState.Id,
				Compensating:      processHistoryItem.Compensating,
				PreviousActivity:  processHistoryItem.WorkflowState.PreviousActivity,
				PreviousElement:   processHistoryItem.WorkflowState.PreviousElement,
			}
		}
		processStatus = append(processStatus, pio)
	}
	c.outJsonIndent(ExecutionOutput{ExecutionId: executionID, Process: processStatus})
}

// OutputDumpProcessInstance outputs a process instance's history
func (c *Json) OutputDumpProcessInstance(history []*model.ProcessHistoryEntry) {
	c.outJsonIndent(history)
}

// OutputDumpExecutionHistory outputs an execution's history
func (c *Json) OutputDumpExecutionHistory(history []*model.ProcessHistoryEntry) {
	c.outJsonIndent(history)
}

// Output outputs the content in json format
func (c *Json) Output(content any) {
	c.outJsonIndent(content)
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
