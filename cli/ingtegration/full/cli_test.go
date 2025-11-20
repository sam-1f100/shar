package full

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/cli/output"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"golang.org/x/exp/slices"
)

func TestCli(t *testing.T) {
	_, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	r1 := cmd[map[string]any](t, "shar workflow list")
	assert.Len(t, r1["Workflow"], 0)
	r2 := cmd[map[string]any](t, "shar servicetask add ../../../integration/shar/simple/simple_test.yaml")
	assert.NotEmpty(t, r2)
	r3 := cmd[map[string]any](t, "shar servicetask list -r=true")
	tasks := r3["Tasks"].([]any)
	firstTask := tasks[0].(map[string]any)
	assert.Len(t, tasks, 1)
	metaData := firstTask["metadata"].(map[string]any)
	assert.Equal(t, metaData["uid"], r2["ServiceTaskID"])
	r4 := cmd[map[string]any](t, `shar bpmn load SimpleWorkflowTest ../../../testdata/simple-workflow.bpmn`)
	assert.NotEmpty(t, r4["WorkflowID"])
	r5 := cmd[map[string]any](t, "shar workflow list")
	workflows := r5["Workflow"].([]any)
	firstWorkflow := workflows[0].(map[string]any)
	assert.Equal(t, "default.SimpleWorkflowTest", firstWorkflow["name"].(string))
	r6 := cmd[map[string]any](t, "shar execution list SimpleWorkflowTest")
	assert.Len(t, r6["Execution"], 0)
	r7 := cmd[map[string]any](t, "shar workflow start SimpleProcess")
	assert.NotEmpty(t, r7["WorkflowID"])
	r8 := cmd[map[string]any](t, "shar execution list SimpleWorkflowTest")
	assert.Len(t, r8["Execution"], 1)
	var r9 output.ExecutionOutput
	var pIDs []output.ProcessInstanceOutput
	var pid0 output.ProcessInstanceOutput

	ts := time.Now()
	for {
		r9 = cmd[output.ExecutionOutput](t, "shar execution status "+r7["ExecutionID"].(string))
		pIDs = r9.Process
		pid0 = pIDs[0]
		if len(pid0.State) < 2 {
			if time.Since(ts) > support.DefaultWait {
				assert.Fail(t, "Timed out")
				break
			}
			time.Sleep(1 * time.Second)
		} else {
			break
		}
	}

	assert.Len(t, pIDs, 1)
	assert.Len(t, pid0.State, 2)
	ix := slices.IndexFunc(pid0.State, func(listOutput output.ProcessStatusListOutput) bool {
		fmt.Println(listOutput.ItemType)
		return listOutput.ItemType == "jobExecute"
	})
	assert.NotEqual(t, -1, ix)
	assert.Equal(t, "executing", pid0.State[ix].CancellationState)
}
