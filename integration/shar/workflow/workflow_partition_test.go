package workflow

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"
)

const (
	svcTask1LocalVarOutVal = int64(1)
	svcTask2LocalVarOutVal = int64(2)
)

func TestPartitionedWorkflowsEvolveIndependently(t *testing.T) {
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	d := &testPartitionedWorkflow{allWfFinished: make(chan struct{}), t: t}
	completedWfNameProcessVars := make(map[string]int64, 2)

	// Register service tasks
	registerTask(ctx, t, cl, "svcTask1.yaml", d.svcTask1)
	registerTask(ctx, t, cl, "svcTask2.yaml", d.svcTask2)

	workflowName := "TestWorkflow"
	app1Partition := "app1"
	testWorkflowV1File := "../../../testdata/test-partitioned-workflow.bpmn"
	testWorkflowV2File := "../../../testdata/test-partitioned-workflow-v2.bpmn"
	processId := "SimpleProcess"

	// Load BPMN workflows
	loadWorkflow(ctx, t, cl, testWorkflowV1File, constants.DEFAULT, workflowName)

	loadWorkflow(ctx, t, cl, testWorkflowV1File, app1Partition, workflowName)
	loadWorkflow(ctx, t, cl, testWorkflowV2File, app1Partition, workflowName)

	execCompleteWatcher := tst.RegisterExecutionComplete(ctx, t, func(state *model.WorkflowState, vars model.Vars) error {
		processVar, err := vars.GetInt64("processVar")
		require.NoError(t, err)
		completedWfNameProcessVars[state.WorkflowName] = processVar

		if len(completedWfNameProcessVars) == 2 {
			defaultPartitionTestWorkflow := fmt.Sprintf("%s.%s", constants.DEFAULT, workflowName)
			app1PartitionTestWorkflow := fmt.Sprintf("%s.%s", app1Partition, workflowName)

			defaultPartitionProcessVar := completedWfNameProcessVars[defaultPartitionTestWorkflow]
			app1PartitionProcessVar := completedWfNameProcessVars[app1PartitionTestWorkflow]

			assert.Equal(t, svcTask1LocalVarOutVal, defaultPartitionProcessVar)
			assert.Equal(t, svcTask2LocalVarOutVal, app1PartitionProcessVar)

			close(d.allWfFinished)
		}

		return nil
	}, watch.WithNamespace(ns), watch.WithProcessID(processId))
	defer execCompleteWatcher.Close(t, "")

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the partitioned and non-partitioned workflows
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: processId})
	require.NoError(t, err)

	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: processId, Partition: app1Partition})
	require.NoError(t, err)

	support.WaitForChan(t, d.allWfFinished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)

}

func TestPartitionedSubWorkflow(t *testing.T) {
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	trace := tracer.Trace(tst.NatsURL)
	defer trace.Close()

	d := &testPartitionedSubWorkflowHandlerDef{finished: make(chan struct{}), t: t}

	processId := "WorkflowDemo"

	registerTask(ctx, t, cl, "sub_workflow_test_BeforeCallingSubProcess.yaml", d.beforeCallingSubProcess)
	registerTask(ctx, t, cl, "sub_workflow_test_DuringSubProcess.yaml", d.duringSubProcess)
	registerTask(ctx, t, cl, "sub_workflow_test_DuringSubProcess-v2.yaml", d.anotherDuringSubProcess)
	registerTask(ctx, t, cl, "sub_workflow_test_AfterCallingSubProcess.yaml", d.afterCallingSubProcess)

	// Load BPMN workflows
	loadWorkflow(ctx, t, cl, "../../../testdata/sub-workflow-child.bpmn", constants.DEFAULT, "SubWorkflowDemo")
	loadWorkflow(ctx, t, cl, "../../../testdata/sub-workflow-parent.bpmn", constants.DEFAULT, "MasterWorkflowDemo")

	//appPartition := "appPartition"
	//loadWorkflow(ctx, t, cl, "../../../testdata/sub-workflow-child.bpmn", appPartition, "SubWorkflowDemo")
	//loadWorkflow(ctx, t, cl, "../../../testdata/sub-workflow-child_v2.bpmn", appPartition, "SubWorkflowDemo")
	//loadWorkflow(ctx, t, cl, "../../../testdata/sub-workflow-parent.bpmn", appPartition, "MasterWorkflowDemo")

	w := tst.RegisterExecutionComplete(ctx, t, func(state *model.WorkflowState, vars model.Vars) error {
		x, err := vars.GetInt64("subOutVar")
		require.NoError(d.t, err)
		assert.Equal(d.t, int64(42), x)
		close(d.finished)
		return nil
	}, watch.WithNamespace(ns), watch.WithProcessID("SubWorkflowDemo"))
	defer w.Close(t, "")

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: processId})
	require.NoError(t, err)

	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testPartitionedSubWorkflowHandlerDef struct {
	finished chan struct{}
	t        *testing.T
}

func (d *testPartitionedSubWorkflowHandlerDef) afterCallingSubProcess(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	x, err := vars.GetInt64("jobVar2")
	require.NoError(d.t, err)
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	fmt.Println(x)
	fmt.Println("carried", carried)
	return model.NewVars(), nil
}

func (d *testPartitionedSubWorkflowHandlerDef) duringSubProcess(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	z, err := vars.GetInt64("subJobInVar")
	require.NoError(d.t, err)
	newVars := model.NewVars()
	newVars.SetInt64("subJobOutVar", z+41)
	return newVars, nil
}

func (d *testPartitionedSubWorkflowHandlerDef) anotherDuringSubProcess(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	z, err := vars.GetInt64("subJobInVar")
	require.NoError(d.t, err)
	newVars := model.NewVars()
	newVars.SetInt64("subJobOutVar", z+4100)
	return newVars, nil
}

func (d *testPartitionedSubWorkflowHandlerDef) beforeCallingSubProcess(_ context.Context, _ task.JobClient, _ model.Vars) (model.Vars, error) {
	newVars := model.NewVars()
	newVars.SetInt64("x", 1)
	return newVars, nil
}

func registerTask(ctx context.Context, t *testing.T, cl *client.Client, taskSpecFile string, taskFn func(ctx context.Context, client task.JobClient, vars model.Vars) (model.Vars, error)) {
	_, err := support.RegisterTaskYamlFile(ctx, cl, taskSpecFile, taskFn)
	require.NoError(t, err)
}

func loadWorkflow(ctx context.Context, t *testing.T, cl *client.Client, testWorkflowFile string, partition string, workflowName string) {
	wfBytes, err := os.ReadFile(testWorkflowFile)
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: workflowName, Partition: partition, WorkflowBPMN: wfBytes})
	require.NoError(t, err)
}

//test the same thing with callable process calls and ensure that caller
//and callee wfs in different partitions can evolve independently

type testPartitionedWorkflow struct {
	allWfFinished chan struct{}
	t             *testing.T
}

func (*testPartitionedWorkflow) svcTask1(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	vars.SetInt64("processVar", svcTask1LocalVarOutVal)
	return vars, nil
}

func (*testPartitionedWorkflow) svcTask2(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	vars.SetInt64("processVar", svcTask2LocalVarOutVal)
	return vars, nil
}
