package intTest

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/client/taskutil"
	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"
)

const (
	mockTaskOneVarKey   = "mockTaskOneVar"
	mockTaskTwoVarKey   = "mockTaskTwoVar"
	mockTaskThreeVarKey = "mockTaskThreeVar"

	mockTaskOneOutput   = "mockTaskOneOut"
	mockTaskTwoOutput   = "mockTaskTwoOut"
	mockTaskThreeOutput = "mockTaskThreeOut"
)

func TestServiceTaskSetMock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tr := tracer.Trace(tst.NatsURL)
	defer tr.Close()
	// Create client
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register ServiceTaskSet tasks - mix of mock and real tasks
	serviceTaskFiles := []string{
		"service_task_mock_one_in_setv0.1.yaml",   // Mock task
		"service_task_mock_two_in_setv0.1.yaml",   // Mock task
		"service_task_mock_three_in_setv0.1.yaml", // Real task with function
	}

	// Register first two as mock tasks (no functions)
	for i := 0; i < 2; i++ {
		_, err = taskutil.LoadTaskFromYamlFile(ctx, cl, serviceTaskFiles[i])
		require.NoError(t, err)
	}

	// Register third task with actual function
	_, err = taskutil.LoadTaskFromYamlFile(ctx, cl, serviceTaskFiles[2])
	require.NoError(t, err)

	_, err = taskutil.RegisterTaskFunctionFromYamlFile(ctx, cl, serviceTaskFiles[2], mockTaskThreeRealFunction)
	require.NoError(t, err)

	completionChan := make(chan model.Vars)

	w := tst.RegisterExecutionComplete(ctx, t, processCompletionListenerMock(completionChan), watch.WithNamespace(ns), watch.WithProcessID("ProcessWithServiceTaskSetMock"))
	defer w.Close(t, "")

	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/service-task-set-mock-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{
		Name:         "service-task-set-mock-workflow",
		WorkflowBPMN: b,
	})
	require.NoError(t, err)

	// Launch process
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{
		ProcessID: "ProcessWithServiceTaskSetMock",
	})
	require.NoError(t, err)

	support.WaitForChan(t, completionChan, time.Second*100, func(completionVars model.Vars) {
		// Verify mock task outputs (should use example values from YAML)
		mockTaskOneVar, err := completionVars.GetString(mockTaskOneVarKey)
		require.NoError(t, err)
		assert.Equal(t, mockTaskOneOutput, mockTaskOneVar)

		mockTaskTwoVar, err := completionVars.GetString(mockTaskTwoVarKey)
		require.NoError(t, err)
		assert.Equal(t, mockTaskTwoOutput, mockTaskTwoVar)

		// Verify real task output (should use actual function result)
		mockTaskThreeVar, err := completionVars.GetString(mockTaskThreeVarKey)
		require.NoError(t, err)
		assert.Equal(t, mockTaskThreeOutput, mockTaskThreeVar)
	})
}

func mockTaskThreeRealFunction(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	vars.SetString(mockTaskThreeVarKey, mockTaskThreeOutput)
	return vars, nil
}

func processCompletionListenerMock(completionChan chan model.Vars) task.ExecutionTerminateFn {
	return func(state *model.WorkflowState, vars model.Vars) error {
		completionChan <- vars
		return nil
	}
}
