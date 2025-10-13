package simple

import (
	"context"
	"os"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestSimpleMockTask(t *testing.T) {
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
	d := &testSimpleMockTaskHandlerDef{t: t, finished: make(chan struct{})}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_mock_task_test.yaml", nil)
	require.NoError(t, err)
	w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess"))
	defer w.Close(t, "")

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow-mock-task.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	newVars := model.NewVars()
	newVars.SetInt64("carried", 32768)
	newVars.SetString("errorCode", "")
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess", Vars: newVars})
	require.NoError(t, err)
	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSimpleMockTaskHandlerDef struct {
	t        *testing.T
	finished chan struct{}
}

func (d *testSimpleMockTaskHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	close(d.finished)
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	processVar, err := vars.GetInt64("processVar")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	assert.Equal(d.t, int64(142), processVar)
	return nil
}
