package simple

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/client/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"

	"github.com/segmentio/ksuid"

	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestCompensate(t *testing.T) {
	t.Parallel()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	tc := tracer.Trace(tst.NatsURL)
	defer tc.Close()
	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task
	d := &testSimpleHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "task1.yaml", d.task1)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "task2.yaml", d.task2)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "compensate_task1.yaml", d.compensate1)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "compensate_task2.yaml", d.compensate2)
	require.NoError(t, err)
	err = cl.RegisterProcessComplete("Compensator", d.processEnd)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/compensate.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "Compensator", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	launchVars := model.NewVars()
	launchVars.SetInt64("compensate", 1)
	executionId, _, err := cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "Compensator", Vars: launchVars})
	require.NoError(t, err)

	go func() {
		fmt.Println("tracking updates", executionId)
		//wip: tst.TrackingUpdatesFor(ns, executionId, d.trackingReceived, 20*time.Second, t)
	}()

	//support.WaitForChan(t, d.trackingReceived, 20*time.Second)
	support.WaitForChan(t, d.finished, 20*time.Second)

	tst.AssertCleanKV(ns, t, 60*time.Second)
	assert.True(t, d.task1hit)
	assert.True(t, d.task2hit)
	assert.True(t, d.compensate1hit)
	assert.True(t, d.compensate2hit)
}

type testSimpleHandlerDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
	task2hit         bool
	task1hit         bool
	compensate1hit   bool
	compensate2hit   bool
}

func (d *testSimpleHandlerDef) task1(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	slog.Info("Task1")
	d.task1hit = true
	return vars, nil
}

func (d *testSimpleHandlerDef) task2(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	slog.Info("Task2")
	d.task2hit = true
	return vars, nil
}
func (d *testSimpleHandlerDef) compensate1(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	slog.Info("Compensate Task1")
	d.compensate1hit = true
	return vars, nil
}
func (d *testSimpleHandlerDef) compensate2(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	slog.Info("Compensate Task2")
	d.compensate2hit = true
	return vars, nil
}
func (d *testSimpleHandlerDef) processEnd(_ context.Context, vars model.Vars, _ *model.Error, _ model.CancellationState) {
	close(d.finished)
}
