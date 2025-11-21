package sub_process

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	"gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"

	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

const (
	app1PartitionName = "app1"
	wfNAme            = "SubProcessTest"
)

var (
	partitionedWfNameEndVars = make(map[string]int64, 2)
)

func TestExpandedSubProcess(t *testing.T) {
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
	d := &testSimpleHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	support.RegisterTask(ctx, t, cl, "simple_task_1_test.yaml", d.task1)
	support.RegisterTask(ctx, t, cl, "simple_task_2_test.yaml", d.task2)
	support.RegisterTask(ctx, t, cl, "simple_task_3_test.yaml", d.task3)

	w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SubProcessTest"))
	defer w.Close(t, "")

	support.LoadWorkflow(ctx, t, cl, "../../../testdata/expanded-subprocess.bpmn", constants.DEFAULT, wfNAme)

	support.LoadWorkflow(ctx, t, cl, "../../../testdata/expanded-subprocess.bpmn", app1PartitionName, wfNAme)
	support.LoadWorkflow(ctx, t, cl, "../../../testdata/expanded-subprocess_v2.bpmn", app1PartitionName, wfNAme)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	startingVars := model.NewVars()
	startingVars.SetInt64("inputVariable", 1)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SubProcessTest", Vars: startingVars})
	require.NoError(t, err)

	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SubProcessTest", Vars: startingVars, Partition: app1PartitionName})
	require.NoError(t, err)

	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSimpleHandlerDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
}

func (d *testSimpleHandlerDef) task1(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.WarnContext(ctx, "An example log message from the Integration Simple task handler")
	taskInput, err := vars.GetInt64("taskInput")
	require.NoError(d.t, err)
	vars.SetInt64("taskOutput", taskInput+1)
	return vars, nil
}

func (d *testSimpleHandlerDef) task2(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.WarnContext(ctx, "An example log message from the Integration Simple task handler")
	taskInput, err := vars.GetInt64("taskInput")
	require.NoError(d.t, err)
	vars.SetInt64("taskOutput", taskInput+3)
	return vars, nil
}

func (d *testSimpleHandlerDef) task3(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.WarnContext(ctx, "example log message")
	taskInput, err := vars.GetInt64("taskInput")
	require.NoError(d.t, err)
	vars.SetInt64("taskOutput", taskInput+5)
	return vars, nil
}

func (d *testSimpleHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	endVarVal, err := vars.GetInt64("outputVariable")
	require.NoError(d.t, err)

	partitionedWfNameEndVars[common.JoinWithDot([]string{state.Partition, state.WorkflowName})] = endVarVal

	if len(partitionedWfNameEndVars) == 2 {
		defaultWfName := fmt.Sprintf("%s.%s", constants.DEFAULT, wfNAme)
		assert.Equal(d.t, int64(5), partitionedWfNameEndVars[defaultWfName])

		app1WfName := fmt.Sprintf("%s.%s", app1PartitionName, wfNAme)
		assert.Equal(d.t, int64(10), partitionedWfNameEndVars[app1WfName])

		close(d.finished)
	}
	return nil
}
