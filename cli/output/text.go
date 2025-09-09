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

// Output outputs the data in text format
func (c *Text) Output(data any) {
	fmt.Printf("%v", data)
}
