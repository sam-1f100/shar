package simple

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"

	"github.com/segmentio/ksuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestSimpleSlice(t *testing.T) {
	t.Parallel()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task
	d := &testSimpleSliceDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_slice_test1.yaml", d.integrationSimple1)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_slice_test2.yaml", d.integrationSimple2)
	require.NoError(t, err)
	w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess"))
	defer w.Close(t, "")

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-slice-workflow.bpmn")
	require.NoError(t, err)

	startingVars := model.NewVars()
	startingVars.SetString("localVar", "dsada")
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess", Vars: startingVars})
	require.NoError(t, err)

	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSimpleSliceDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
}

func (d *testSimpleSliceDef) integrationSimple1(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Hi")
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	vars.SetInt64s("ints", []int64{2, 4, 6, 8})
	return vars, nil
}

func (d *testSimpleSliceDef) integrationSimple2(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Hi")
	ints, err := vars.GetInt64s("ints")
	require.NoError(d.t, err)
	vars.SetInt64("lastInt", ints[len(ints)-1])
	return vars, nil
}

func (d *testSimpleSliceDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	carried, err := vars.GetInt64("finalInt")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(8), carried)
	close(d.finished)
	return nil
}
