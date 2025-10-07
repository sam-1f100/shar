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

func TestSimpleRetry_ThrowWorkflowError(t *testing.T) {
	t.Parallel()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	ns := ksuid.New().String()
	// Dial shar
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task
	d := &testSimpleRetryThrowWorkflowErrorHandlerDef{t: t, finished: make(chan struct{})}
	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_retry_ThrowWorkflowError.yaml", d.integrationSimple)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_retry_ThrowWorkflowErrorHandle.yaml", d.integrationError)
	require.NoError(t, err)
	w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess"))
	defer w.Close(t, "")

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-error-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess"})
	require.NoError(t, err)
	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSimpleRetryThrowWorkflowErrorHandlerDef struct {
	t        *testing.T
	finished chan struct{}
}

func (d *testSimpleRetryThrowWorkflowErrorHandlerDef) integrationSimple(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	return nil, fmt.Errorf("deliberate test fail")
}

func (d *testSimpleRetryThrowWorkflowErrorHandlerDef) integrationError(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	vars.SetInt64("processVar", 69)

	return vars, nil
}

func (d *testSimpleRetryThrowWorkflowErrorHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	processVar, err := vars.GetInt64("processVar")
	require.NoError(d.t, err)
	assert.Equal(d.t, model.CancellationState_completed, state.State)
	assert.Equal(d.t, int64(69), processVar)
	close(d.finished)
	return nil
}
