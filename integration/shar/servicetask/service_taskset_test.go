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
)

const (
	svcTaskSetOneVarKey   = "svcTaskSetOneVar"
	svcTaskSetTwoVarKey   = "svcTaskSetTwoVar"
	svcTaskSetThreeVarKey = "svcTaskSetThreeVar"

	taskOneOutput        = "taskOneOut"
	taskTwoOutput        = "taskTwoOut"
	taskThreeOutput      = "taskThreeOut"
	taskOneOutputUpdated = "taskOneOutUpdated"
)

func TestServiceTaskSet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	//create client
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	serviceTaskFilesAndFns := map[string]task.ServiceFn{
		"service_task_one_in_setv0.1.yaml":   taskOne,
		"service_task_two_in_setv0.1.yaml":   taskTwo,
		"service_task_three_in_setv0.1.yaml": taskThree,
	}

	for serviceTaskFile, serviceTaskFn := range serviceTaskFilesAndFns {
		//reg tasks + fns
		_, err = taskutil.LoadTaskFromYamlFile(ctx, cl, serviceTaskFile)
		require.NoError(t, err)

		_, err = taskutil.RegisterTaskFunctionFromYamlFile(ctx, cl, serviceTaskFile, serviceTaskFn)
		require.NoError(t, err)
	}

	completionChan := make(chan model.Vars)

	w := tst.RegisterExecutionComplete(ctx, t, processCompletionListener(completionChan), watch.WithNamespace(ns), watch.WithProcessID("ProcessWithServiceTaskSet"))
	defer w.Close(t, "")

	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/service-task-set-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{
		Name:         "service-task-set-workflow",
		WorkflowBPMN: b,
	})
	require.NoError(t, err)

	// Launch process
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{
		ProcessID: "ProcessWithServiceTaskSet",
	})
	require.NoError(t, err)

	support.WaitForChan(t, completionChan, time.Second*30, func(completionVars model.Vars) {
		svcTaskOneVar, err := completionVars.GetString(svcTaskSetOneVarKey)
		require.NoError(t, err)
		assert.Equal(t, taskOneOutput, svcTaskOneVar)

		svcTaskTwoVar, err := completionVars.GetString(svcTaskSetTwoVarKey)
		require.NoError(t, err)
		assert.Equal(t, taskTwoOutput, svcTaskTwoVar)

		svcTaskThreeVar, err := completionVars.GetString(svcTaskSetThreeVarKey)
		require.NoError(t, err)
		assert.Equal(t, taskThreeOutput, svcTaskThreeVar)
	})
}

func TestServiceTaskMovedIntoSetIsInvoked(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ns := ksuid.New().String()
	bpmn := "../../../testdata/simple-service-task-set-workflow.bpmn"

	serviceTaskNotInSet := "service_task_one_not_yet_in_setv0.1.yaml"
	svcTaskFn := taskOne
	expectedCompletionVars := func(t *testing.T) func(completionVars model.Vars) {
		return func(completionVars model.Vars) {
			svcTaskOneVar, err := completionVars.GetString(svcTaskSetOneVarKey)
			require.NoError(t, err)
			assert.Equal(t, taskOneOutput, svcTaskOneVar)
		}
	}

	runBPMNProcessAwaitExpectedResult(ctx, t, ns, serviceTaskNotInSet, svcTaskFn, bpmn, expectedCompletionVars)

	//move the service task into a task set, it should be executed on the next process launch
	serviceTaskInSet := "service_task_one_in_setv0.1.yaml"
	svcTaskFn = taskOneUpdated
	expectedCompletionVars = func(t *testing.T) func(completionVars model.Vars) {
		return func(completionVars model.Vars) {
			svcTaskOneVar, err := completionVars.GetString(svcTaskSetOneVarKey)
			require.NoError(t, err)
			assert.Equal(t, taskOneOutputUpdated, svcTaskOneVar)
		}
	}

	runBPMNProcessAwaitExpectedResult(ctx, t, ns, serviceTaskInSet, svcTaskFn, bpmn, expectedCompletionVars)
}

func runBPMNProcessAwaitExpectedResult(ctx context.Context, t *testing.T, ns string, serviceTaskFile string, svcTaskFn func(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error), bpmn string, expectedCompletionVars func(t *testing.T) func(completionVars model.Vars)) {
	//create client
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	completionChan := make(chan model.Vars)

	//register process completion
	w := tst.RegisterExecutionComplete(ctx, t, processCompletionListener(completionChan), watch.WithNamespace(ns), watch.WithProcessID("ProcessWithServiceTaskSet"))
	defer w.Close(t, "")

	//reg tasks + fns
	_, err = taskutil.LoadTaskFromYamlFile(ctx, cl, serviceTaskFile)
	require.NoError(t, err)
	_, err = taskutil.RegisterTaskFunctionFromYamlFile(ctx, cl, serviceTaskFile, svcTaskFn)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile(bpmn)
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{
		Name:         "service-task-set-workflow",
		WorkflowBPMN: b,
	})
	require.NoError(t, err)

	//start client listeners
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch process
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{
		ProcessID: "ProcessWithServiceTaskSet",
	})
	require.NoError(t, err)

	support.WaitForChan(t, completionChan, time.Second*30, expectedCompletionVars(t))
}

func taskOne(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	vars.SetString(svcTaskSetOneVarKey, taskOneOutput)
	return vars, nil
}

func taskOneUpdated(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	vars.SetString(svcTaskSetOneVarKey, taskOneOutputUpdated)
	return vars, nil
}

func taskTwo(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	vars.SetString(svcTaskSetTwoVarKey, taskTwoOutput)
	return vars, nil
}

func taskThree(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	vars.SetString(svcTaskSetThreeVarKey, taskThreeOutput)
	return vars, nil
}

func processCompletionListener(completionChan chan model.Vars) task.ExecutionTerminateFn {
	return func(state *model.WorkflowState, vars model.Vars) error {
		completionChan <- vars
		return nil
	}
}
