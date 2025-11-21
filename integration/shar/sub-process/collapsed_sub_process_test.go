package sub_process

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	"gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
)

const (
	partitionName = "app1"
	workflowName  = "SubProcessTest"
)

var (
	partitionedWfNameOutVars = make(map[string]int64, 2)
)

func TestCollapsedSubProcess(t *testing.T) {
	t.Parallel()

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns), client.WithOTELService("simple-test", "1.0.0"))

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task
	d := &testColSimpleHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	support.RegisterTask(ctx, t, cl, "simple_task_1_test.yaml", d.task1)
	support.RegisterTask(ctx, t, cl, "simple_task_2_test.yaml", d.task2)
	support.RegisterTask(ctx, t, cl, "simple_task_3_test.yaml", d.task3)

	w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SubProcessTest"))
	defer w.Close(t, "")

	// Load BPMN workflow
	//default partition
	support.LoadWorkflow(ctx, t, cl, "../../../testdata/collapsed-subprocess.bpmn", constants.DEFAULT, workflowName)

	//app1 partition
	support.LoadWorkflow(ctx, t, cl, "../../../testdata/collapsed-subprocess.bpmn", partitionName, workflowName)
	support.LoadWorkflow(ctx, t, cl, "../../../testdata/collapsed-subprocess_v2.bpmn", partitionName, workflowName)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	startingVars := model.NewVars()
	startingVars.SetInt64("inputVariable", 1)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SubProcessTest", Vars: startingVars})
	require.NoError(t, err)

	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SubProcessTest", Vars: startingVars, Partition: partitionName})
	require.NoError(t, err)

	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testColSimpleHandlerDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
}

func (d *testColSimpleHandlerDef) task1(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.WarnContext(ctx, "An example log message from the Integration Simple task handler")
	taskInput, err := vars.GetInt64("taskInput")
	require.NoError(d.t, err)
	vars.SetInt64("taskOutput", taskInput+1)
	return vars, nil
}

func (d *testColSimpleHandlerDef) task2(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.DebugContext(ctx, "An example log message from the Integration Simple task handler")
	taskInput, err := vars.GetInt64("taskInput")
	require.NoError(d.t, err)
	vars.SetInt64("taskOutput", taskInput+3)
	return vars, nil
}

func (d *testColSimpleHandlerDef) task3(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.DebugContext(ctx, "example log message")
	taskInput, err := vars.GetInt64("taskInput")
	require.NoError(d.t, err)
	vars.SetInt64("taskOutput", taskInput+5)
	return vars, nil
}

func (d *testColSimpleHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	outputVarVal, err := vars.GetInt64("outputVariable")
	require.NoError(d.t, err)

	partitionedWfNameOutVars[common.JoinWithDot([]string{state.Partition, state.WorkflowName})] = outputVarVal

	if len(partitionedWfNameOutVars) == 2 {
		defaultPartitionWfName := fmt.Sprintf("%s.%s", constants.DEFAULT, workflowName)
		assert.Equal(d.t, int64(5), partitionedWfNameOutVars[defaultPartitionWfName])

		partitionedWfName := fmt.Sprintf("%s.%s", partitionName, workflowName)
		assert.Equal(d.t, int64(10), partitionedWfNameOutVars[partitionedWfName])

		close(d.finished)
	}

	return nil
}
